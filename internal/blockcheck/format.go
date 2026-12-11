// Package blockcheck 实现带块校验的块式数据文件：写入路径把校验和与
// 数据一起发布、按批 fsync（组提交），读取路径在返回任何内容之前完成
// 整块校验；离线定位用分片并行扫描与硬件 CRC，单坏块定位与数据量近线性
// 但与机器核数并行，常驻内存只与扫描工作组数有关。
//
// 本包针对的事故形态：开启块校验后写入吞吐 88000 条/秒掉到 21000 条/秒，
// 而只有 1 块损坏时定位耗时 240 秒。旧路径逐条 fsync、写后回读校验、
// 定位串行逐块 ReadAt 并逐块分配缓冲，I/O 与分配开销随记录数线性放大。
// 新路径的写入热路径只做一次内存拷贝，校验和在整块落盘时计算（CRC32C，
// 硬件指令），fsync 按 4MiB 组提交；定位路径每 worker 顺序大块 pread、
// 复用固定缓冲，8 个 worker 并行校验。
//
// 正确性边界：
//   - 损坏块一律返回 *CorruptError（errors.Is(err, model.ErrCorrupt)），
//     绝不返回未通过校验的内容；
//   - 块一旦发布（meta 中的 blockCount 之前、并且已 fsync）不再原地改写，
//     并发读者看到的块内容与校验结论恒定；
//   - 首块、末块、空文件、恰好满块、文件尾部截断都有明确行为，不 panic。
package blockcheck

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"gokv/internal/model"
)

const (
	// HeaderSize 是数据块头部字节数。
	HeaderSize = 28
	// MetaVersion 是文件元信息版本。
	MetaVersion uint32 = 1
	// MinSlotSize 是槽位下限（头部 + 至少 36 字节载荷）。
	MinSlotSize = 64
	// MaxSlotSize 是槽位上限，防止元信息被破坏后分配失控。
	MaxSlotSize = 1 << 20
	// DefaultSlotSize 是默认槽位（数据块）字节数。
	DefaultSlotSize = 4096
	// DefaultSyncBytes 是默认组提交阈值。
	DefaultSyncBytes = 4 << 20
)

// 魔数仅用于快速识别错位读；真正的完整性由 CRC32C 保证。
const (
	dataMagic uint32 = 0x474b5644 // "DVKG"
	metaMagic uint32 = 0x474b564d // "MVKG"
)

// crcTable 使用 Castagnoli 多项式，amd64/arm64 上走硬件指令。
var crcTable = crc32.MakeTable(crc32.Castagnoli)

func sum(b []byte) uint32 { return crc32.Checksum(b, crcTable) }

// FaultKind 是坏块类别，按最先失败的校验项分类。
type FaultKind int

const (
	FaultNone FaultKind = iota
	FaultShortRead
	FaultMagic
	FaultHeaderCRC
	FaultBlockID
	FaultLength
	FaultPayloadCRC
	FaultIO
	FaultMeta
)

var faultNames = map[FaultKind]string{
	FaultNone:       "none",
	FaultShortRead:  "short-read",
	FaultMagic:      "magic",
	FaultHeaderCRC:  "header-crc",
	FaultBlockID:    "block-id",
	FaultLength:     "length",
	FaultPayloadCRC: "payload-crc",
	FaultIO:         "io",
	FaultMeta:       "meta",
}

func (k FaultKind) String() string {
	if s, ok := faultNames[k]; ok {
		return s
	}
	return fmt.Sprintf("fault(%d)", int(k))
}

// CorruptError 携带坏块号与类别；Unwrap 后 errors.Is(err, model.ErrCorrupt)
// 成立。调用方既能按类别区分，也能按骨架既有错误处理。
type CorruptError struct {
	Block  int64 // 期望的块号；元信息损坏为 -1
	Kind   FaultKind
	Detail string
}

func (e *CorruptError) Error() string {
	where := fmt.Sprintf("块 %d", e.Block)
	if e.Block < 0 {
		where = "文件元信息"
	}
	if e.Detail == "" {
		return fmt.Sprintf("%s损坏（%s）", where, e.Kind)
	}
	return fmt.Sprintf("%s损坏（%s）：%s", where, e.Kind, e.Detail)
}

// Unwrap 让 errors.Is(err, model.ErrCorrupt) 成立。
func (e *CorruptError) Unwrap() error { return model.ErrCorrupt }

// Block 是一块已经通过校验的载荷。Data 是独立副本，调用方可安全持有。
type Block struct {
	ID   int64
	Gen  uint32
	Data []byte
	Sum  uint32 // Data 的 CRC32C
}

// Verify 重新计算校验和，返回块内容是否仍然完好。
func (b Block) Verify() bool { return sum(b.Data) == b.Sum }

// Clone 返回独立副本（深拷贝载荷）。
func (b Block) Clone() Block {
	return Block{ID: b.ID, Gen: b.Gen, Data: append([]byte(nil), b.Data...), Sum: b.Sum}
}

// Record 是块内的一条键值记录。
type Record struct {
	Key   string
	Value []byte
}

// Records 解码块内记录；块校验通过后仍检查每条记录的边界，防止越界。
func (b Block) Records() ([]Record, error) {
	return decodeRecords(b.Data)
}

// Corrupt 翻转载荷中的一个字节且不改校验和，模拟介质坏块；pos 越界或
// 空载荷时返回原块副本，便于边界测试。
func Corrupt(b Block, pos int) Block {
	out := b.Clone()
	if pos >= 0 && pos < len(out.Data) {
		out.Data[pos] ^= 0xff
	}
	return out
}

// encodeRecord 把一条记录追加进 buf；要求记录能装进 payloadCap。
func encodeRecord(buf []byte, key string, val []byte) []byte {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(val)))
	buf = append(buf, hdr[:]...)
	buf = append(buf, key...)
	buf = append(buf, val...)
	return buf
}

func decodeRecords(payload []byte) ([]Record, error) {
	var out []Record
	for off := 0; off < len(payload); {
		if off+8 > len(payload) {
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
		off += 8
		if kl <= 0 || vl < 0 || off+kl+vl > len(payload) {
			return nil, model.ErrCorrupt
		}
		key := string(payload[off : off+kl])
		off += kl
		val := append([]byte(nil), payload[off:off+vl]...)
		off += vl
		out = append(out, Record{Key: key, Value: val})
	}
	return out, nil
}

type header struct {
	id         int64
	payloadLen int
	payloadSum uint32
	gen        uint32
}

func encodeHeader(dst []byte, h header) {
	binary.LittleEndian.PutUint32(dst[0:4], dataMagic)
	binary.LittleEndian.PutUint64(dst[4:12], uint64(h.id))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(h.payloadLen))
	binary.LittleEndian.PutUint32(dst[16:20], h.payloadSum)
	binary.LittleEndian.PutUint32(dst[20:24], h.gen)
	binary.LittleEndian.PutUint32(dst[24:28], sum(dst[0:24]))
}

// decodeSlot 校验一个（可能因文件截断而不完整）槽位。
// raw 是读到的字节；want 是期望块号；payloadCap 是单块载荷上限。
func decodeSlot(raw []byte, want int64, payloadCap int) (Block, *CorruptError) {
	if len(raw) < HeaderSize {
		return Block{}, &CorruptError{Block: want, Kind: FaultShortRead,
			Detail: fmt.Sprintf("头部只读到 %d/%d 字节", len(raw), HeaderSize)}
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != dataMagic {
		return Block{}, &CorruptError{Block: want, Kind: FaultMagic, Detail: "数据块魔数不匹配"}
	}
	if got, exp := binary.LittleEndian.Uint32(raw[24:28]), sum(raw[0:24]); got != exp {
		return Block{}, &CorruptError{Block: want, Kind: FaultHeaderCRC,
			Detail: fmt.Sprintf("头部 CRC %08x != %08x", got, exp)}
	}
	h := header{
		id:         int64(binary.LittleEndian.Uint64(raw[4:12])),
		payloadLen: int(binary.LittleEndian.Uint32(raw[12:16])),
		payloadSum: binary.LittleEndian.Uint32(raw[16:20]),
		gen:        binary.LittleEndian.Uint32(raw[20:24]),
	}
	if h.id != want {
		return Block{}, &CorruptError{Block: want, Kind: FaultBlockID,
			Detail: fmt.Sprintf("槽位记录的块号为 %d", h.id)}
	}
	if h.payloadLen < 0 || h.payloadLen > payloadCap {
		return Block{}, &CorruptError{Block: want, Kind: FaultLength,
			Detail: fmt.Sprintf("载荷长度 %d 超出上限 %d", h.payloadLen, payloadCap)}
	}
	if len(raw) < HeaderSize+h.payloadLen {
		return Block{}, &CorruptError{Block: want, Kind: FaultShortRead,
			Detail: fmt.Sprintf("载荷只读到 %d/%d 字节", len(raw)-HeaderSize, h.payloadLen)}
	}
	data := raw[HeaderSize : HeaderSize+h.payloadLen]
	if got := sum(data); got != h.payloadSum {
		return Block{}, &CorruptError{Block: want, Kind: FaultPayloadCRC,
			Detail: fmt.Sprintf("载荷 CRC %08x != %08x", got, h.payloadSum)}
	}
	return Block{ID: h.id, Gen: h.gen, Data: append([]byte(nil), data...), Sum: h.payloadSum}, nil
}

// meta 是槽位 0 的文件元信息。
type meta struct {
	version    uint32
	slotSize   int
	payloadCap int
	count      int64
}

func encodeMeta(dst []byte, m meta) {
	binary.LittleEndian.PutUint32(dst[0:4], metaMagic)
	binary.LittleEndian.PutUint32(dst[4:8], m.version)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(m.slotSize))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(m.payloadCap))
	binary.LittleEndian.PutUint64(dst[16:24], uint64(m.count))
	binary.LittleEndian.PutUint32(dst[24:28], sum(dst[0:24]))
}

func decodeMeta(raw []byte) (meta, *CorruptError) {
	if len(raw) < HeaderSize {
		return meta{}, &CorruptError{Block: -1, Kind: FaultMeta, Detail: "元信息槽位不足"}
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != metaMagic {
		return meta{}, &CorruptError{Block: -1, Kind: FaultMeta, Detail: "元信息魔数不匹配"}
	}
	if got, exp := binary.LittleEndian.Uint32(raw[24:28]), sum(raw[0:24]); got != exp {
		return meta{}, &CorruptError{Block: -1, Kind: FaultMeta,
			Detail: fmt.Sprintf("元信息 CRC %08x != %08x", got, exp)}
	}
	m := meta{
		version:    binary.LittleEndian.Uint32(raw[4:8]),
		slotSize:   int(binary.LittleEndian.Uint32(raw[8:12])),
		payloadCap: int(binary.LittleEndian.Uint32(raw[12:16])),
		count:      int64(binary.LittleEndian.Uint64(raw[16:24])),
	}
	if m.version != MetaVersion {
		return meta{}, &CorruptError{Block: -1, Kind: FaultMeta,
			Detail: fmt.Sprintf("不支持的版本 %d", m.version)}
	}
	if m.slotSize < MinSlotSize || m.slotSize > MaxSlotSize ||
		m.payloadCap != m.slotSize-HeaderSize || m.count < 0 {
		return meta{}, &CorruptError{Block: -1, Kind: FaultMeta,
			Detail: fmt.Sprintf("元信息字段非法：slot=%d cap=%d count=%d", m.slotSize, m.payloadCap, m.count)}
	}
	return m, nil
}

// checkSlot 在 scan.go 中定义为“只校验不拷贝”的热路径版本。
