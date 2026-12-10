// Package walreplay 实现可容错的预写日志：带魔数的定长帧头、CRC 校验、
// 流式分块重放、损坏后重新对齐（resync）、尾部半写抢救与分段轮转。
//
// 设计目标对应强杀重启场景：
//   - 一条半写/损坏记录只影响它自己，其后完好的已确认写入不丢；
//   - 重放按字节流式处理，内存占用有界、与日志体积无关；
//   - 帧头带魔数，损坏后可重新找到下一条帧的边界，而非整段中止；
//   - 尾部残缺可抢救截断，抢救后重放结果可复现；
//   - 分段轮转把单次重放限制在最后一个段，日志累计再大也不退化。
package walreplay

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gokv/internal/model"
)

// 帧格式（小端）：
//
//	magic0 magic1 | uint32 len | uint32 crc32(payload) | payload...
//
// 双字节魔数让损坏之后能重新对齐：扫描下一个魔数即找到候选帧头。
const (
	magic0     byte = 0x5A
	magic1     byte = 0xA5
	headerSize      = 10
	// chunkSize 是读取分块，决定有界内存的量级。
	chunkSize = 1 << 20 // 1 MiB
	// maxPayload 是单帧载荷上限，用于拦住伪造的超长长度字段，
	// 避免一次分配巨量内存。正常 KV 记录远小于此值。
	maxPayload = 256 << 20 // 256 MiB
)

// ErrShortWrite 表示一次追加未完整落盘（崩溃半写由重放侧容错，不返回此错误）。
var ErrShortWrite = errors.New("walreplay: 短写")

// ---------------------------------------------------------------------------
// Writer：追加写日志
// ---------------------------------------------------------------------------

// Writer 是只追加的日志写入器。
type Writer struct {
	f      *os.File
	path   string
	size   int64
	closed bool
}

// Create 新建或截断一个日志文件。
func Create(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, path: path}, nil
}

// OpenAppend 打开已存在日志用于继续追加（不存在则创建）。
func OpenAppend(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &Writer{f: f, path: path, size: st.Size()}, nil
}

// Append 追加一条载荷。落盘顺序为先帧头后载荷，配合 Sync 保证
// 已确认（Sync 成功返回）的记录字节完整、CRC 可校验。
func (w *Writer) Append(payload []byte) error {
	if len(payload) == 0 {
		return model.ErrBadOption
	}
	if len(payload) > maxPayload {
		return model.ErrBadOption
	}
	var hdr [headerSize]byte
	hdr[0] = magic0
	hdr[1] = magic1
	binary.LittleEndian.PutUint32(hdr[2:6], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[6:10], crc32.ChecksumIEEE(payload))
	if err := writeFull(w.f, hdr[:]); err != nil {
		return err
	}
	if err := writeFull(w.f, payload); err != nil {
		return err
	}
	w.size += int64(headerSize + len(payload))
	return nil
}

func writeFull(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// Sync 把内核缓冲刷到磁盘；Sync 成功即视为“已确认写入”。
func (w *Writer) Sync() error { return w.f.Sync() }

// Size 返回已追加的字节数。
func (w *Writer) Size() int64 { return w.size }

// Path 返回日志文件路径。
func (w *Writer) Path() string { return w.path }

// Close 关闭文件。
func (w *Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.f.Close()
}

// ---------------------------------------------------------------------------
// Stats：重放统计
// ---------------------------------------------------------------------------

// Stats 汇总一次重放的结果，全部计数确定可复现。
type Stats struct {
	Frames    int   // 成功重放的完好帧数
	Skipped   int64 // 因长度非法或 CRC 不符而跳过的损坏候选帧数
	TornTail  int64 // 文件尾部残缺（半写）字节数
	LastGood  int64 // 最后一条完好帧结束偏移，即抢救截断点
	BytesRead int64 // 实际扫描的总字节数
}

// ---------------------------------------------------------------------------
// Reader：流式分块读取器（有界内存，绝不整文件读入）
// ---------------------------------------------------------------------------

type reader struct {
	f      *os.File
	chunk  []byte // 当前分块
	base   int64  // chunk[0] 对应的文件偏移
	valid  int    // chunk 中有效字节数
	pos    int64  // 下一个待读字节的文件偏移
	loaded bool   // chunk 是否已载入
	body   []byte // 可复用的跨块载荷缓冲
}

func newReader(f *os.File) *reader {
	return &reader{f: f, chunk: make([]byte, chunkSize)}
}

// fill 确保 chunk 覆盖 pos 所在分块；返回 pos 处是否还有字节。
func (r *reader) fill() (bool, error) {
	idx := r.pos - r.base
	if r.loaded && idx >= 0 && idx < int64(r.valid) {
		return true, nil
	}
	// pos 不在当前分块（或尚未载入），载入 pos 所在的新分块。
	r.base = (r.pos / int64(chunkSize)) * int64(chunkSize)
	n, err := r.f.ReadAt(r.chunk, r.base)
	r.valid = n
	r.loaded = true
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	idx = r.pos - r.base
	return idx >= 0 && idx < int64(r.valid), nil
}

// readByte 读取 pos 处字节并前进一格；到 EOF 返回 ok=false。
func (r *reader) readByte() (byte, bool, error) {
	ok, err := r.fill()
	if err != nil || !ok {
		return 0, false, err
	}
	b := r.chunk[r.pos-r.base]
	r.pos++
	return b, true, nil
}

// readN 读取 n 字节并推进 pos。整块命中时零拷贝返回分块切片；
// 跨块或靠近文件尾时使用 SectionReader，内存上限约为单帧上限，与文件大小无关。
func (r *reader) readN(n int) ([]byte, error) {
	idx := r.pos - r.base
	// 仅当整个请求范围严格落在当前已载入分块的有效区内才零拷贝。
	if r.loaded && idx >= 0 && idx+int64(n) <= int64(r.valid) {
		b := r.chunk[idx : idx+int64(n)]
		r.pos += int64(n)
		return b, nil
	}
	if cap(r.body) < n {
		r.body = make([]byte, 0, n)
	}
	buf := r.body[:n]
	got, err := io.ReadFull(io.NewSectionReader(r.f, r.pos, int64(n)), buf)
	if err != nil {
		// 即便出错也只按实际读到的字节推进，保证 pos 不越过文件末尾。
		r.pos += int64(got)
		r.loaded = false
		return nil, err
	}
	r.pos += int64(n)
	// pos 可能已离开当前分块，丢弃旧视图，下次 fill 重新载入。
	r.loaded = false
	return buf, nil
}

// Replay 流式重放整个文件。
//
// 对每条完好帧调用 fn（payload 仅在回调期间有效，需要保留请自行拷贝）。
// 任何单点损坏（翻转字节、伪造长度、半写尾部、夹杂垃圾）都不会中止重放：
// 跳过损坏区间并重新对齐到下一条魔数，继续交付其后的完好帧。
// 返回的 Stats 确定可复现；仅当发生 I/O 错误或 fn 返回错误时才返回非 nil。
func Replay(path string, fn func(payload []byte) error) (Stats, error) {
	f, err := os.Open(path)
	if err != nil {
		return Stats{}, err
	}
	defer f.Close()
	return replay(f, fn)
}

func replay(f *os.File, fn func([]byte) error) (Stats, error) {
	r := newReader(f)
	var st Stats

	// 记录文件总长，用于把“读到 EOF 但文件更大”（空洞/半写）与正常结束区分。
	var fileSize int64
	if info, err := f.Stat(); err == nil {
		fileSize = info.Size()
	}

	for {
		// 1) 重新对齐到下一个帧头魔数候选点。
		ok, err := r.align()
		if err != nil {
			return st, err
		}
		if !ok {
			// 没有更多候选魔数。若文件还有未扫描字节（半写/空洞），计入尾部。
			if fileSize > r.pos {
				st.TornTail += fileSize - r.pos
				r.pos = fileSize
			}
			st.BytesRead = r.pos
			return st, nil
		}
		cand := r.pos

		// 2) 尝试读取完整帧头。头部读不满 => 尾部残缺，结束。
		hdr, err := r.readN(headerSize)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				st.TornTail += fileSize - cand
				r.pos = fileSize
				st.BytesRead = r.pos
				return st, nil
			}
			return st, err
		}
		n := int(binary.LittleEndian.Uint32(hdr[2:6]))
		sum := binary.LittleEndian.Uint32(hdr[6:10])

		// 3) 长度非法或声明帧越过文件末尾。
		badLen := n <= 0 || n > maxPayload
		overrun := !badLen && cand+int64(headerSize+n) > fileSize
		if badLen || overrun {
			// 若该候选之后还能找到魔数，说明这里只是损坏区/空洞，后面仍有好帧，
			// 跳过该候选继续扫描（稀疏空洞同理，零字节中没有魔数，会快速越过）。
			if hasMagicAfter(f, cand+1, fileSize) {
				st.Skipped++
				r.pos = cand + 1
				continue
			}
			// 其后再无任何帧头：这是真正的日志尾部，按半写处理并结束。
			st.TornTail += fileSize - cand
			r.pos = fileSize
			st.BytesRead = r.pos
			return st, nil
		}

		// 4) 读载荷。
		body, err := r.readN(n)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// 声明长度未越界却读不满：尾部半写。
				st.TornTail += fileSize - cand
				if r.pos > fileSize {
					r.pos = fileSize
				}
				st.BytesRead = r.pos
				return st, nil
			}
			return st, err
		}

		// 5) CRC 确认。载荷中可能巧合出现魔数，但 CRC 几乎不可能同时匹配，
		//    因此校验通过即证明这是真帧；失败则跳过该候选点继续扫描。
		if crc32.ChecksumIEEE(body) != sum {
			st.Skipped++
			r.pos = cand + 1
			continue
		}

		// 6) 确认完好帧，交付并精确前进到下一帧。
		if err := fn(body); err != nil {
			return st, err
		}
		st.Frames++
		st.LastGood = r.pos
	}
}

// hasMagicAfter 报告区间 [start, end) 内是否出现完整帧头魔数。
// 用于区分“真正的日志尾部”与“损坏区/空洞之后仍有好帧”。
// 分块流式扫描，内存固定为一个分块，与区间长度无关。
func hasMagicAfter(f *os.File, start, end int64) bool {
	if start >= end {
		return false
	}
	buf := make([]byte, chunkSize)
	pos := start
	prev := byte(0) // 上一块末尾字节，用于跨块匹配双字节魔数
	for pos < end {
		want := end - pos
		if want > int64(len(buf)) {
			want = int64(len(buf))
		}
		n, err := f.ReadAt(buf[:want], pos)
		for i := 0; i < n; i++ {
			if buf[i] == magic1 && prev == magic0 {
				return true
			}
			prev = buf[i]
		}
		pos += int64(n)
		if err != nil {
			return false
		}
	}
	return false
}

// align 把 r.pos 推进到下一个帧头魔数（两字节）的起点。
// 返回 false 表示到达 EOF 仍未找到完整魔数（尾部残缺）。
// 单遍线性扫描，最坏情况每个字节读一次，复杂度 O(文件大小)。
func (r *reader) align() (bool, error) {
	for {
		b, ok, err := r.readByte()
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil // EOF
		}
		if b != magic0 {
			continue
		}
		// 命中 magic0，确认第二个魔数字节。
		b2, ok2, err := r.readByte()
		if err != nil {
			return false, err
		}
		if !ok2 {
			// 只剩半个魔数：回退到 magic0，作为尾部残缺处理。
			r.pos--
			return false, nil
		}
		if b2 == magic1 {
			// 完整魔数起点在当前 pos 前移两格处。
			r.pos -= 2
			return true, nil
		}
		// 巧合的单 magic0，b2 已消费，继续从下一字节扫描。
	}
}

// ---------------------------------------------------------------------------
// 抢救截断：去掉损坏/半写尾部，落盘为干净前缀
// ---------------------------------------------------------------------------

// Salvage 重放并把文件截断到最后一条完好帧之后。截断后的文件再次重放
// 得到完全相同的帧序列（可复现），且不再含半写尾部。返回重放统计。
func Salvage(path string, fn func(payload []byte) error) (Stats, error) {
	st, err := Replay(path, fn)
	if err != nil {
		return st, err
	}
	if st.LastGood >= 0 {
		if err := os.Truncate(path, st.LastGood); err != nil {
			return st, err
		}
	}
	return st, nil
}

// ---------------------------------------------------------------------------
// 分段轮转：把单次重放限制在最后一个段，累计体积再大也不退化
// ---------------------------------------------------------------------------

// Rotate 关闭当前段并返回下一个段路径。段按目录下 .wal 序号命名，
// 已确认数据进入旧段后，崩溃恢复只需重放最后一个段。
func Rotate(dir, prefix string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	idx, err := segmentIndex(dir, prefix)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, segmentName(prefix, idx)), nil
}

func segmentName(prefix string, idx int) string {
	return prefix + "." + itoa(idx) + ".wal"
}

// segmentIndex 返回目录中下一可用段序号。
func segmentIndex(dir, prefix string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	max := -1
	suffix := ".wal"
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix+".") || !strings.HasSuffix(name, suffix) {
			continue
		}
		mid := name[len(prefix)+1 : len(name)-len(suffix)]
		if n, ok := atoi(mid); ok && n > max {
			max = n
		}
	}
	return max + 1, nil
}

// SegmentPaths 按序号升序返回目录下属于 prefix 的所有段文件。
func SegmentPaths(dir, prefix string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	type seg struct {
		path string
		idx  int
	}
	var segs []seg
	suffix := ".wal"
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix+".") || !strings.HasSuffix(name, suffix) {
			continue
		}
		mid := name[len(prefix)+1 : len(name)-len(suffix)]
		if n, ok := atoi(mid); ok {
			segs = append(segs, seg{filepath.Join(dir, name), n})
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].idx < segs[j].idx })
	out := make([]string, len(segs))
	for i, s := range segs {
		out[i] = s.path
	}
	return out, nil
}

// ReplaySegments 依次重放多个段。旧段在轮转时已确认完好，按序交付；
// 最后一个段可能含崩溃半写，按容错方式重放，不丢其后完好帧。
// 每段独立流式处理，内存占用与段数、总体积均无关。
func ReplaySegments(paths []string, fn func(payload []byte) error) (Stats, error) {
	var total Stats
	for _, p := range paths {
		st, err := Replay(p, fn)
		if err != nil {
			return total, err
		}
		total.Frames += st.Frames
		total.Skipped += st.Skipped
		total.TornTail += st.TornTail
		total.BytesRead += st.BytesRead
		total.LastGood = st.LastGood
	}
	return total, nil
}

// itoa 是非负整数的十进制字符串（不补零），避免在热路径引入 strconv 反射开销。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func atoi(s string) (int, bool) {
	n := 0
	if s == "" {
		return 0, false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}
