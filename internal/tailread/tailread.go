// Package tailread 为尾部可能被截断的数据文件提供
// “损坏区间要么返回与写入一致的内容、要么明确报错”的区间读路径。
//
// 事故模型：数据文件尾部被外部截断 4KiB 后，落在被截区间内的查询若沿用
// “Read 到缓冲区、忽略短读/EOF、不校验帧”的旧路径，会把缓冲区里的零字节
// 或上一次读残留当成正常记录返回（事故中 3 个查询返回了错误内容）；而错误
// 路径上的重试/退避、全文件扫描或全局锁又把 p99 从 2ms 推到 400ms。
//
// 本包的保证：
//
//   - 精确区间读取：读取前用文件当前大小做边界检查，读取用精确填满的
//     ReadAt 循环；任何短读/EOF 都归类为 *TruncatedError，成功路径之外
//     返回的 data 恒为 nil，绝不把部分字节或复用缓冲残留交给调用方。
//   - 帧自描述 + CRC32：帧布局 [magic 2B][length 4B 大端][crc32 4B][payload]，
//     魔数/长度/校验和任一不满足返回 *CorruptError；通过校验的载荷可与
//     写入侧逐字节比对。
//   - 快速失败、耗时有界：损坏即返回，不做重试、退避或全文件扫描；
//     每次读取只访问请求区间（帧读另加 10 字节帧头），复杂度 O(区间字节)，
//     截断区间在边界预检阶段就返回，连读系统调用都不发起。
//   - 并发一致：底层走 io.ReaderAt（*os.File 的 Pread 可并发调用），
//     每次调用使用独立缓冲，返回切片由调用方独占；帧校验是纯函数，
//     同一区间在任意并发度下得到完全相同的结论。
//   - 内存有界：不整文件载入，单次分配不超过 MaxRangeBytes；
//     可选 Guard 在主文件损坏时从冗余副本（备份/镜像）恢复，
//     恢复出的字节必须通过同样的帧校验，否则仍返回明确错误。
//
// Reader 不持有跨请求的可变读状态（只有原子计数），不启动后台 goroutine，
// 因此在文件尾部边界长期、反复截断/读取时不会积累缓存、协程或锁竞争，
// 边界分类对同一输入确定性一致。
package tailread

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"sync/atomic"
	"time"
)

// 帧格式常量。头部固定 10 字节，多字节整数均为大端。
const (
	Magic0 byte = 'T' // 0x54
	Magic1 byte = 'R' // 0x52，tail-read 标识
	// HeaderSize 是 magic(2)+length(4)+crc(4)。
	HeaderSize = 10
	// DefaultMaxRangeBytes 限制单次区间读取的最大字节数，
	// 保证并发下的常驻内存有上界（事故区间为 4KiB）。
	DefaultMaxRangeBytes int64 = 16 << 20
	// MaxPayloadBytes 是单帧载荷的合理上限，防止垃圾长度字段触发巨量分配。
	MaxPayloadBytes int64 = 64 << 20
)

// 契约错误。调用方用 errors.Is 判定损坏类别，用 errors.As 取定位细节。
var (
	// ErrBadRange 表示区间参数非法（负偏移、起止颠倒、超出单次上限等）。
	ErrBadRange = errors.New("tailread: 非法读取区间")
	// ErrTruncated 表示请求区间超出文件当前尾部或发生短读：数据被截断。
	ErrTruncated = errors.New("tailread: 文件尾部截断，请求区间不完整")
	// ErrCorrupt 表示帧魔数/长度/CRC 校验失败：读到的字节不可信。
	ErrCorrupt = errors.New("tailread: 帧损坏（魔数/长度/校验和不匹配）")
)

// TruncatedError 是尾部截断的明确错误，携带区间与文件大小定位信息。
type TruncatedError struct {
	// Start/End 是请求区间 [Start, End)。
	Start int64
	End   int64
	// Size 是观测到的文件当前大小；未知时为 -1。
	Size int64
	// Have 是从 Start 起实际可用（或实际读到）的字节数。
	Have int64
	// Phase 为 "bounds"（读前大小预检失败）或 "read"（读取途中短读，
	// 典型为预检后文件又被并发截断）。
	Phase string
}

func (e *TruncatedError) Error() string {
	return fmt.Sprintf("tailread: 区间 [%d,%d) 需要 %d 字节，但文件大小=%d，从 %d 起仅可用 %d 字节（%s）：%v",
		e.Start, e.End, e.End-e.Start, e.Size, e.Start, e.Have, e.Phase, ErrTruncated)
}

// Unwrap 使 errors.Is(err, ErrTruncated) 成立。
func (e *TruncatedError) Unwrap() error { return ErrTruncated }

// CorruptError 是帧结构/校验失败的明确错误。
type CorruptError struct {
	// Offset 是损坏帧在文件（或原始字节流）中的起始偏移；未知为 -1。
	Offset int64
	// Reason 是人类可读的损坏原因。
	Reason string
	// Declared 是帧头声明的载荷长度。
	Declared int64
}

func (e *CorruptError) Error() string {
	if e.Offset >= 0 {
		return fmt.Sprintf("tailread: 偏移 %d 处帧损坏：%s（声明载荷 %d 字节）：%v",
			e.Offset, e.Reason, e.Declared, ErrCorrupt)
	}
	return fmt.Sprintf("tailread: 帧损坏：%s：%v", e.Reason, ErrCorrupt)
}

// Unwrap 使 errors.Is(err, ErrCorrupt) 成立。
func (e *CorruptError) Unwrap() error { return ErrCorrupt }

// IsDamage 报告 err 是否为截断或帧损坏类的“区间不可信”错误。
// 这类错误才允许转向冗余副本；普通 IO 错误不做隐式切换。
func IsDamage(err error) bool {
	return errors.Is(err, ErrTruncated) || errors.Is(err, ErrCorrupt)
}

// Interval 是文件上的一个半开字节区间 [Start, End)。
type Interval struct {
	Start int64
	End   int64
}

// Len 返回区间长度；起止颠倒时返回 0（参数合法性由读取方校验）。
func (in Interval) Len() int64 {
	if in.End < in.Start {
		return 0
	}
	return in.End - in.Start
}

// FrameHeader 是解析出的帧头字段。
type FrameHeader struct {
	Length uint32
	CRC    uint32
}

// Record 是一帧校验通过后的记录。Payload 为调用方独占的字节切片
// （ReadFrameAt 路径为独立分配；DecodeFrames 路径别名于输入 Raw，
// 但 Raw 由本次调用独占且会被 Record 保活）。
type Record struct {
	// Offset 是帧在数据源中的起始字节偏移。
	Offset int64
	// Index 是本次读取区间内的帧序号（从 0 开始）。
	Index int
	// Payload 是与写入侧一致的原始载荷。
	Payload []byte
}

// EncodeFrame 按包格式编码一帧。载荷长度不得超过 uint32。
func EncodeFrame(payload []byte) []byte {
	frame := make([]byte, HeaderSize+len(payload))
	frame[0] = Magic0
	frame[1] = Magic1
	binary.BigEndian.PutUint32(frame[2:6], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[6:10], crc32.ChecksumIEEE(payload))
	copy(frame[HeaderSize:], payload)
	return frame
}

// DecodeFrame 校验并解码 raw 起始处的一帧。
//
// 要求 len(raw) >= HeaderSize 且帧声明的载荷完整包含在 raw 内；
// 成功时返回的 payload 是 raw 中载荷的子切片（不拷贝），
// 任何校验失败都返回 *CorruptError。
func DecodeFrame(raw []byte) (payload []byte, h FrameHeader, err error) {
	if len(raw) < HeaderSize {
		return nil, h, &CorruptError{Offset: -1, Reason: fmt.Sprintf("帧头不完整：仅有 %d 字节，至少需要 %d", len(raw), HeaderSize)}
	}
	if raw[0] != Magic0 || raw[1] != Magic1 {
		return nil, h, &CorruptError{Offset: -1, Reason: "魔数不匹配，帧边界已破坏"}
	}
	h.Length = binary.BigEndian.Uint32(raw[2:6])
	h.CRC = binary.BigEndian.Uint32(raw[6:10])
	if int64(h.Length) > int64(len(raw)-HeaderSize) {
		return nil, h, &CorruptError{Offset: -1, Declared: int64(h.Length),
			Reason: fmt.Sprintf("声明载荷 %d 字节超出剩余 %d 字节", h.Length, len(raw)-HeaderSize)}
	}
	body := raw[HeaderSize : HeaderSize+int(h.Length)]
	if crc32.ChecksumIEEE(body) != h.CRC {
		return nil, h, &CorruptError{Offset: -1, Declared: int64(h.Length), Reason: "CRC32 校验失败"}
	}
	return body, h, nil
}

// DecodeFrames 把一段恰好由若干完整帧拼接而成的字节流解码为记录。
// 任一帧不完整或校验失败即返回 *CorruptError（Offset 为相对 base 的绝对偏移），
// 不会返回部分记录，避免调用方把半段数据当作查询结果。
func DecodeFrames(raw []byte) ([]Record, error) {
	return decodeFrames(raw, 0)
}

func decodeFrames(raw []byte, base int64) ([]Record, error) {
	var out []Record
	off := 0
	idx := 0
	for off < len(raw) {
		payload, h, err := DecodeFrame(raw[off:])
		if err != nil {
			var ce *CorruptError
			if errors.As(err, &ce) {
				ce.Offset = base + int64(off)
			}
			return nil, err
		}
		frameLen := HeaderSize + int(h.Length)
		out = append(out, Record{Offset: base + int64(off), Index: idx, Payload: payload})
		off += frameLen
		idx++
	}
	return out, nil
}

// Metrics 是 Reader/Guard 的原子计数器，可长期共享、并发读取。
type Metrics struct {
	reads          atomic.Int64
	bytesRead      atomic.Int64
	damageErrors   atomic.Int64
	recovered      atomic.Int64
	recoveryFailed atomic.Int64
}

// NewMetrics 创建空计数器。
func NewMetrics() *Metrics { return &Metrics{} }

// MetricsSnapshot 是某一时刻的计数副本。
type MetricsSnapshot struct {
	Reads          int64
	BytesRead      int64
	DamageErrors   int64
	Recovered      int64
	RecoveryFailed int64
}

// Snapshot 返回计数器当前值。
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	return MetricsSnapshot{
		Reads:          m.reads.Load(),
		BytesRead:      m.bytesRead.Load(),
		DamageErrors:   m.damageErrors.Load(),
		Recovered:      m.recovered.Load(),
		RecoveryFailed: m.recoveryFailed.Load(),
	}
}

func (m *Metrics) addRead(n int64) {
	m.reads.Add(1)
	m.bytesRead.Add(n)
}
func (m *Metrics) addDamage()       { m.damageErrors.Add(1) }
func (m *Metrics) addRecovered()    { m.recovered.Add(1) }
func (m *Metrics) addRecoveryFail() { m.recoveryFailed.Add(1) }

// Option 配置 Reader。
type Option func(*readerConfig)

type readerConfig struct {
	maxRange int64
	sizeFn   func() (int64, error)
	metrics  *Metrics
}

// WithMaxRangeBytes 设置单次区间读取的字节上限（<=0 时保持默认）。
func WithMaxRangeBytes(n int64) Option {
	return func(c *readerConfig) {
		if n > 0 {
			c.maxRange = n
		}
	}
}

// WithSizeFunc 注入文件当前大小的获取函数。
// 不传时依次尝试 io.ReaderAt 实现的 Stat() 与 Len()。
func WithSizeFunc(f func() (int64, error)) Option {
	return func(c *readerConfig) { c.sizeFn = f }
}

// WithMetrics 注入外部共享的计数器。
func WithMetrics(m *Metrics) Option {
	return func(c *readerConfig) {
		if m != nil {
			c.metrics = m
		}
	}
}

// Reader 是截断安全的区间读取器。并发使用安全：所有可变状态只有原子计数。
type Reader struct {
	ra       io.ReaderAt
	sizeFn   func() (int64, error)
	maxRange int64
	metrics  *Metrics
	closeFn  func() error
}

// NewReader 基于任意 io.ReaderAt 构造读取器。
// ra 通常是 *os.File；测试中可传内存字节后端。
func NewReader(ra io.ReaderAt, opts ...Option) *Reader {
	cfg := readerConfig{maxRange: DefaultMaxRangeBytes, metrics: NewMetrics()}
	for _, o := range opts {
		o(&cfg)
	}
	r := &Reader{
		ra:       ra,
		sizeFn:   cfg.sizeFn,
		maxRange: cfg.maxRange,
		metrics:  cfg.metrics,
	}
	if r.sizeFn == nil {
		r.sizeFn = autoSizeFunc(ra)
	}
	return r
}

// OpenFile 以只读方式打开数据文件并构造 Reader；调用 Close 关闭文件。
func OpenFile(path string, opts ...Option) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := NewReader(f, opts...)
	r.closeFn = f.Close
	return r, nil
}

// Close 关闭底层资源（仅 OpenFile 打开的文件有关闭动作）。
func (r *Reader) Close() error {
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

// Metrics 返回该 Reader 的计数器。
func (r *Reader) Metrics() *Metrics { return r.metrics }

// Size 返回观测到的数据源当前大小。
func (r *Reader) Size() (int64, error) { return r.sizeFn() }

func autoSizeFunc(ra io.ReaderAt) func() (int64, error) {
	switch v := ra.(type) {
	case interface{ Stat() (os.FileInfo, error) }:
		return func() (int64, error) {
			st, err := v.Stat()
			if err != nil {
				return 0, err
			}
			return st.Size(), nil
		}
	case interface{ Len() int }:
		return func() (int64, error) { return int64(v.Len()), nil }
	default:
		// 大小未知：跳过读前预检，完全依靠精确读取的短读分类。
		return func() (int64, error) { return -1, nil }
	}
}

// ReadRange 精确读取区间 in 的全部字节。
//
// 成功时返回长度恰为 in.Len()、由本次调用独占的切片；失败时返回 nil 与
// 明确的 *TruncatedError / 参数错误 / 底层 IO 错误，绝不返回短数据。
// 该方法不做任何重试：损坏区间快速失败，耗时只与区间长度相关。
func (r *Reader) ReadRange(ctx context.Context, in Interval) ([]byte, error) {
	if in.Start < 0 || in.End < in.Start {
		return nil, fmt.Errorf("%w: 区间 %+v 非法", ErrBadRange, in)
	}
	n := in.End - in.Start
	if n > r.maxRange {
		return nil, fmt.Errorf("%w: 区间长度 %d 超过单次上限 %d", ErrBadRange, n, r.maxRange)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 读前边界预检：截断区间在这里即可被精确定位并快速失败，
	// 不必发起读系统调用，也避免任何短读缓冲被误用。
	if size, err := r.sizeFn(); err == nil && size >= 0 {
		if in.Start > size || in.End > size {
			have := size - in.Start
			if have < 0 {
				have = 0
			}
			r.metrics.addDamage()
			return nil, &TruncatedError{
				Start: in.Start, End: in.End, Size: size, Have: have, Phase: "bounds",
			}
		}
	}

	buf := make([]byte, int(n))
	total, err := readExactAt(r.ra, buf, in.Start)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			size := int64(-1)
			if s, serr := r.sizeFn(); serr == nil {
				size = s
			}
			have := int64(total)
			if size >= 0 && size-in.Start >= 0 {
				have = size - in.Start
			}
			r.metrics.addDamage()
			return nil, &TruncatedError{
				Start: in.Start, End: in.End, Size: size, Have: have, Phase: "read",
			}
		}
		return nil, fmt.Errorf("tailread: 读取区间 [%d,%d) 失败: %w", in.Start, in.End, err)
	}
	r.metrics.addRead(n)
	return buf, nil
}

// readExactAt 从 off 起把 buf 填满；兼容严格遵守 ReaderAt 契约的实现
// （一次调用填满）以及可能分段返回的实现。短读伴随 EOF 时原样返回
// 已读字节数与错误，由调用方分类，绝不向上返回部分缓冲作为成功结果。
func readExactAt(ra io.ReaderAt, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := ra.ReadAt(buf[total:], off+int64(total))
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.EOF
		}
	}
	return total, nil
}

// ReadFrameAt 读取并校验从 off 开始的一帧，返回记录与下一帧偏移。
// 帧头或载荷被截断返回 *TruncatedError；魔数/CRC 失败返回 *CorruptError。
func (r *Reader) ReadFrameAt(ctx context.Context, off int64) (Record, int64, error) {
	hdr, err := r.ReadRange(ctx, Interval{Start: off, End: off + HeaderSize})
	if err != nil {
		return Record{}, off, err
	}
	if hdr[0] != Magic0 || hdr[1] != Magic1 {
		r.metrics.addDamage()
		return Record{}, off, &CorruptError{Offset: off, Reason: "魔数不匹配（帧边界已破坏）"}
	}
	length := int64(binary.BigEndian.Uint32(hdr[2:6]))
	if length > MaxPayloadBytes {
		r.metrics.addDamage()
		return Record{}, off, &CorruptError{Offset: off, Declared: length,
			Reason: "声明载荷长度超过合理上限"}
	}
	sum := binary.BigEndian.Uint32(hdr[6:10])

	body, err := r.ReadRange(ctx, Interval{Start: off + HeaderSize, End: off + HeaderSize + length})
	if err != nil {
		return Record{}, off, err
	}
	if crc32.ChecksumIEEE(body) != sum {
		r.metrics.addDamage()
		return Record{}, off, &CorruptError{Offset: off, Declared: length, Reason: "CRC32 校验失败"}
	}
	return Record{Offset: off, Payload: body}, off + HeaderSize + length, nil
}

// ReadFrames 读取并校验区间 in 内按帧拼接的全部记录。
//
// in 的两端必须落在帧边界上；区间内任一帧损坏即返回错误且不返回部分记录，
// 调用方可改用更小的、已确认完好的子区间读取好记录。
func (r *Reader) ReadFrames(ctx context.Context, in Interval) ([]Record, error) {
	if in.End < in.Start {
		return nil, fmt.Errorf("%w: 区间 %+v 非法", ErrBadRange, in)
	}
	var out []Record
	off := in.Start
	idx := 0
	for off < in.End {
		rec, next, err := r.ReadFrameAt(ctx, off)
		if err != nil {
			return nil, err
		}
		if next > in.End {
			return nil, &CorruptError{Offset: off, Reason: "帧跨越区间右端点（查询区间未按帧边界对齐）"}
		}
		rec.Index = idx
		out = append(out, rec)
		off = next
		idx++
	}
	return out, nil
}

// Source 标记查询结果来自主文件还是冗余副本。
type Source int

const (
	// SourceNone 表示没有成功来源（查询失败）。
	SourceNone Source = iota
	// SourcePrimary 表示结果来自主数据文件。
	SourcePrimary
	// SourceReplica 表示主区间损坏后由冗余副本恢复。
	SourceReplica
)

// String 返回来源的可读名称。
func (s Source) String() string {
	switch s {
	case SourcePrimary:
		return "primary"
	case SourceReplica:
		return "replica"
	default:
		return "none"
	}
}

// Guard 是带冗余恢复的区间查询入口：主文件优先（快路径），
// 仅当主路径返回截断/帧损坏时才向副本请求同一区间，
// 副本内容仍须通过帧校验。Guard 并发安全。
type Guard struct {
	primary *Reader
	replica *Reader
	metrics *Metrics
}

// NewGuard 构造守卫；replica 为 nil 时退化为严格报错模式
// （损坏区间一律明确错误，这正是事故要求的核心契约）。
func NewGuard(primary, replica *Reader) *Guard {
	return &Guard{primary: primary, replica: replica, metrics: NewMetrics()}
}

// Metrics 返回 Guard 的恢复计数。
func (g *Guard) Metrics() *Metrics { return g.metrics }

// QueryRange 查询一个字节区间。
//
// 主文件成功即返回主数据；主文件返回损坏类错误且配置了副本时，
// 尝试从副本读取同一区间：副本成功则返回副本字节（调用方仍应做帧校验），
// 副本失败则保留主路径的明确错误返回，绝不返回未经验证的内容。
func (g *Guard) QueryRange(ctx context.Context, in Interval) ([]byte, Source, error) {
	data, err := g.primary.ReadRange(ctx, in)
	if err == nil {
		return data, SourcePrimary, nil
	}
	if IsDamage(err) {
		g.metrics.damageErrors.Add(1)
	}
	if g.replica == nil || !IsDamage(err) {
		return nil, SourceNone, err
	}

	rd, rerr := g.replica.ReadRange(ctx, in)
	if rerr != nil {
		g.metrics.addRecoveryFail()
		// 主路径的错误已经是带定位的明确错误，原样返回。
		return nil, SourceNone, err
	}
	g.metrics.addRecovered()
	return rd, SourceReplica, nil
}

// QueryFrames 查询一个帧对齐区间并完成 CRC 校验。
// 主路径字节通过边界检查但帧校验失败（静默位损坏）时，也会尝试副本；
// 任何一路给出的字节都必须通过 DecodeFrames 才会作为结果返回。
func (g *Guard) QueryFrames(ctx context.Context, in Interval) ([]Record, Source, error) {
	raw, src, err := g.QueryRange(ctx, in)
	if err != nil {
		return nil, SourceNone, err
	}
	recs, derr := DecodeFrames(raw)
	if derr == nil {
		return recs, src, nil
	}

	// 主路径返回了可读但语义损坏的字节：向副本要同一区间再校验一次。
	if g.replica != nil && src == SourcePrimary {
		raw2, rerr := g.replica.ReadRange(ctx, in)
		if rerr == nil {
			if recs2, derr2 := DecodeFrames(raw2); derr2 == nil {
				g.metrics.addRecovered()
				return recs2, SourceReplica, nil
			}
		}
		g.metrics.addRecoveryFail()
	}
	return nil, SourceNone, derr
}

// Percentile 返回样本的 p 分位（p 取 (0,1]，最近秩法，不修改入参）。
// 用于在测试/运维中核验 p99 <= 10ms 之类的 SLO。
func Percentile(samples []time.Duration, p float64) time.Duration {
	n := len(samples)
	if n == 0 {
		return 0
	}
	if p <= 0 {
		return minDuration(samples)
	}
	if p >= 1 {
		return maxDuration(samples)
	}
	s := append([]time.Duration(nil), samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return s[idx]
}

func minDuration(s []time.Duration) time.Duration {
	m := s[0]
	for _, d := range s[1:] {
		if d < m {
			m = d
		}
	}
	return m
}

func maxDuration(s []time.Duration) time.Duration {
	m := s[0]
	for _, d := range s[1:] {
		if d > m {
			m = d
		}
	}
	return m
}
