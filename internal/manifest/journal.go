// journal.go 实现 manifest 编辑日志的帧编解码与尾部半记录恢复。
//
// 日志是只追加的二进制文件 manifest.log，每一帧描述一条文件版本编辑
// （新增 / 删除）。帧布局全部小端：
//
//	magic   [4]byte  固定 "MFJ1"
//	length  uint32   载荷字节数
//	crc     uint32   载荷的 CRC32-IEEE
//	payload []byte   Record 的定长头 + 名称
//
// 帧头固定 12 字节。崩溃可能在追加一帧的中途发生，于是文件尾部留下
// 半条记录：帧头不完整、声明长度超出文件剩余、载荷 CRC 对不上或载荷
// 本身无法解码。ScanJournal 在这些边界处停止并给出最后一个一致偏移
// GoodLen；LoadJournal/TruncateJournal 把日志截断到该偏移，使重启后
// 日志恰好等于“上一个一致状态”，之后的追加从干净边界继续。
package manifest

import (
	"encoding/binary"
	"hash/crc32"
	"os"
)

const (
	// FrameMagic 是帧首魔数，用来在字节流里重新对齐帧边界。
	FrameMagic = "MFJ1"
	// FrameHeaderSize 是 magic(4)+length(4)+crc(4)。
	FrameHeaderSize = 12
	// maxNameLen 限制文件名长度，与载荷定长编码的 uint16 长度字段匹配。
	maxNameLen = 255
	// payloadFixedSize 是 seq(8)+op(1)+level(4)+bytes(8)+namelen(2)。
	payloadFixedSize = 23
)

// Op 是编辑操作类型。
type Op uint8

const (
	// OpAdd 新增或登记一个文件。
	OpAdd Op = 1
	// OpRemove 删除一个文件登记。
	OpRemove Op = 2
)

// Record 是一条带单调序号的版本编辑，是日志里的最小持久化单元。
type Record struct {
	Seq   int64
	Op    Op
	Level int
	Name  string
	Bytes int64
}

// FileMeta 把记录转换成 Version 使用的文件元数据。
func (r Record) FileMeta() FileMeta {
	return FileMeta{Level: r.Level, Name: r.Name, Bytes: r.Bytes}
}

// TornTail 描述日志尾部无法构成完整有效帧的位置与原因。
type TornTail struct {
	// At 是坏帧（或残缺帧头）的起始偏移，也就是最后一个一致边界。
	At int64
	// Reason 取值：short-header / bad-magic / bad-length /
	// short-payload / bad-crc / bad-payload。
	Reason string
	// Declared 是帧头声明的载荷长度；帧头不可读时为 0。
	Declared int
	// Remain 是扫描到该位置时文件剩余字节数。
	Remain int
}

// JournalState 是一次日志扫描的结果。
type JournalState struct {
	// Records 是边界之前全部完整且校验通过的记录，按日志顺序排列。
	Records []Record
	// GoodLen 是最后一个有效帧结束后的偏移，即可安全保留 / 截断到的长度。
	GoodLen int64
	// Size 是扫描时日志文件的总字节数。
	Size int64
	// Torn 非空表示尾部存在半条或坏记录。
	Torn *TornTail
}

// EncodePayload 把记录编码成载荷字节。
func EncodePayload(r Record) ([]byte, error) {
	name := []byte(r.Name)
	if err := SafeName(r.Name); err != nil {
		return nil, err
	}
	if len(name) > maxNameLen {
		return nil, ErrUnsafeName
	}
	if r.Seq <= 0 || r.Bytes < 0 {
		return nil, ErrBadRecord
	}
	if r.Op != OpAdd && r.Op != OpRemove {
		return nil, ErrBadRecord
	}
	b := make([]byte, 0, payloadFixedSize+len(name))
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(r.Seq))
	b = append(b, tmp[:]...)
	b = append(b, byte(r.Op))
	binary.LittleEndian.PutUint32(tmp[:4], uint32(r.Level))
	b = append(b, tmp[:4]...)
	binary.LittleEndian.PutUint64(tmp[:], uint64(r.Bytes))
	b = append(b, tmp[:]...)
	binary.LittleEndian.PutUint16(tmp[:2], uint16(len(name)))
	b = append(b, tmp[:2]...)
	b = append(b, name...)
	return b, nil
}

// DecodePayload 解析载荷；要求载荷长度与名称长度精确吻合。
func DecodePayload(p []byte) (Record, error) {
	if len(p) < payloadFixedSize {
		return Record{}, ErrBadRecord
	}
	r := Record{
		Seq:   int64(binary.LittleEndian.Uint64(p[0:8])),
		Op:    Op(p[8]),
		Level: int(int32(binary.LittleEndian.Uint32(p[9:13]))),
		Bytes: int64(binary.LittleEndian.Uint64(p[13:21])),
	}
	nameLen := int(binary.LittleEndian.Uint16(p[21:23]))
	if nameLen > maxNameLen || payloadFixedSize+nameLen != len(p) {
		return Record{}, ErrBadRecord
	}
	r.Name = string(p[payloadFixedSize:])
	if err := SafeName(r.Name); err != nil {
		return Record{}, err
	}
	if r.Seq <= 0 || r.Bytes < 0 || (r.Op != OpAdd && r.Op != OpRemove) {
		return Record{}, ErrBadRecord
	}
	return r, nil
}

// EncodeFrame 把记录编码成完整帧（帧头 + 载荷）。
func EncodeFrame(r Record) ([]byte, error) {
	payload, err := EncodePayload(r)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, FrameHeaderSize+len(payload))
	copy(frame[0:4], FrameMagic)
	binary.LittleEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	copy(frame[FrameHeaderSize:], payload)
	return frame, nil
}

// ScanJournal 顺序扫描日志字节，返回一致前缀中的记录与尾部损坏信息。
// 它不修改输入，也不要求文件存在。
func ScanJournal(raw []byte) JournalState {
	st := JournalState{Size: int64(len(raw))}
	off := 0
	for off < len(raw) {
		remain := len(raw) - off
		if remain < FrameHeaderSize {
			st.Torn = &TornTail{At: int64(off), Reason: "short-header", Remain: remain}
			break
		}
		if string(raw[off:off+4]) != FrameMagic {
			st.Torn = &TornTail{At: int64(off), Reason: "bad-magic", Remain: remain}
			break
		}
		n := int(binary.LittleEndian.Uint32(raw[off+4 : off+8]))
		sum := binary.LittleEndian.Uint32(raw[off+8 : off+12])
		if n <= 0 {
			st.Torn = &TornTail{At: int64(off), Reason: "bad-length", Declared: n, Remain: remain}
			break
		}
		if off+FrameHeaderSize+n > len(raw) {
			st.Torn = &TornTail{
				At:       int64(off),
				Reason:   "short-payload",
				Declared: n,
				Remain:   remain,
			}
			break
		}
		body := raw[off+FrameHeaderSize : off+FrameHeaderSize+n]
		if crc32.ChecksumIEEE(body) != sum {
			st.Torn = &TornTail{At: int64(off), Reason: "bad-crc", Declared: n, Remain: remain}
			break
		}
		rec, err := DecodePayload(body)
		if err != nil {
			st.Torn = &TornTail{At: int64(off), Reason: "bad-payload", Declared: n, Remain: remain}
			break
		}
		st.Records = append(st.Records, rec)
		off += FrameHeaderSize + n
		st.GoodLen = int64(off)
	}
	return st
}

// LoadJournal 读取并扫描日志文件；文件不存在时返回空状态。
func LoadJournal(path string) (JournalState, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return JournalState{}, nil
		}
		return JournalState{}, err
	}
	return ScanJournal(raw), nil
}

// TruncateJournal 把日志截断到 goodLen 并刷盘，丢弃尾部半条 / 坏记录。
func TruncateJournal(path string, goodLen int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(goodLen); err != nil {
		return err
	}
	return f.Sync()
}
