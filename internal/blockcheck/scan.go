package blockcheck

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ScanOptions 控制离线扫描。
type ScanOptions struct {
	// Workers 是并行 worker 数；<=0 取 min(NumCPU, 8)。
	Workers int
	// ChunkSlots 是每个 worker 单次 pread 覆盖的槽位数，默认 512
	// （4KiB 槽位下约 2MiB）。
	ChunkSlots int
}

func (o ScanOptions) normalized() ScanOptions {
	if o.Workers <= 0 {
		n := runtime.NumCPU()
		if n > 8 {
			n = 8
		}
		if n < 1 {
			n = 1
		}
		o.Workers = n
	}
	if o.ChunkSlots <= 0 {
		o.ChunkSlots = 512
	}
	return o
}

// Fault 是一处坏块。
type Fault struct {
	Block  int64
	Slot   int64
	Kind   FaultKind
	Detail string
}

// ScanResult 是一次全量扫描的结果。扫描永不因为坏块提前结束：每个已
// 发布槽位都会被读到并校验，坏块不会吞掉后续块，也不会被当作正常块。
type ScanResult struct {
	SlotSize  int
	Slots     int64 // 扫过的数据槽位数
	Bad       int64
	FirstBad  int64 // 首个坏块号；无坏块为 -1
	BytesRead int64
	Elapsed   time.Duration
	Faults    []Fault // 按块号升序
	Truncated bool    // 文件尾部不足一个完整槽位
	MetaCount int64   // 元信息声明块数
	FileBytes int64
}

// Healthy 判断是否全部通过。
func (r *ScanResult) Healthy() bool { return r.Bad == 0 }

// BadIDs 返回坏块号（升序）。
func (r *ScanResult) BadIDs() []int64 {
	out := make([]int64, len(r.Faults))
	for i := range r.Faults {
		out[i] = r.Faults[i].Block
	}
	return out
}

// ThroughputMiB 返回扫描吞吐（MiB/s）。
func (r *ScanResult) ThroughputMiB() float64 {
	if r.Elapsed <= 0 {
		return 0
	}
	return float64(r.BytesRead) / r.Elapsed.Seconds() / (1 << 20)
}

func (r *ScanResult) String() string {
	first := "无"
	if r.FirstBad >= 0 {
		first = fmt.Sprintf("%d", r.FirstBad)
	}
	return fmt.Sprintf("扫描 %d 槽位，坏 %d，首个坏块 %s，读 %d 字节，%.0f MiB/s，%.1fms",
		r.Slots, r.Bad, first, r.BytesRead, r.ThroughputMiB(), float64(r.Elapsed.Microseconds())/1000)
}

// Scan 全量校验块文件。它定位**所有**坏块（不只是第一个），并用固定
// 大小、按 worker 复用的缓冲区做顺序大块读取，避免逐槽位 ReadAt 与
// 逐块分配带来的线性开销。
func Scan(path string, opt ScanOptions) (*ScanResult, error) {
	opt = opt.normalized()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// 期望扫描的块数取元信息声明值；元信息损坏时回退为物理可容纳的块数，
	// 让 Scan 仍能报告“元信息损坏”而不会误读越界。
	count := int64(-1)
	head := make([]byte, DefaultSlotSize)
	if n, rerr := f.ReadAt(head, 0); n >= HeaderSize {
		_ = rerr // 短读也能拿到元信息头部，交给 decodeMeta 判定
		if m, cerr := decodeMeta(head[:n]); cerr == nil {
			count = m.count
		}
	}
	if count < 0 {
		st, err := f.Stat()
		if err != nil {
			return nil, err
		}
		count = st.Size() / DefaultSlotSize
		if count > 0 {
			count--
		}
	}
	res, scanErr := scanFile(f, count, opt)
	if scanErr != nil {
		return nil, scanErr
	}
	return res, nil
}

// ScanStore 扫描一个正打开的 Store（用于在线自检 API）。
// Scan 对当前已发布的块做在线自检。只扫描发布水位以内的块：并发写入
// 正在追加的尾部不在扫描范围内，因此不会出现“元信息领先于数据”，
// 也不会和正在进行的组提交互相干扰。
func (s *Store) Scan(opt ScanOptions) (*ScanResult, error) {
	opt = opt.normalized()
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	return scanFile(s.f, s.published.Load(), opt)
}

// scanFile 扫描槽位 0..count 的物理范围。count 是“应存在的已发布块数”；
// 未写满的文件尾部不计入扫描，也不会被误判为缺失块。
func scanFile(f *os.File, count int64, opt ScanOptions) (*ScanResult, error) {
	start := time.Now()
	// 元信息槽位：先读前 DefaultSlotSize 字节，从中取真实槽位大小。
	head := make([]byte, DefaultSlotSize)
	n, err := f.ReadAt(head, 0)
	if err != nil && !(errors.Is(err, io.EOF) && n >= HeaderSize) {
		return nil, err
	}
	if n < HeaderSize {
		return nil, &CorruptError{Block: -1, Kind: FaultMeta, Detail: "文件不含完整元信息"}
	}
	m, cerr := decodeMeta(head[:n])
	res := &ScanResult{SlotSize: m.slotSize, FirstBad: -1, MetaCount: count, FileBytes: (1 + count) * int64(m.slotSize)}
	if cerr != nil {
		res.Bad = 1
		res.FirstBad = -1
		res.Faults = []Fault{{Block: -1, Slot: 0, Kind: cerr.Kind, Detail: cerr.Detail}}
		res.Elapsed = time.Since(start)
		return res, nil
	}

	slot := int64(m.slotSize)
	total := count
	if total < 0 {
		total = 0
	}
	res.Slots = total
	// 期望范围内但物理文件短于该范围的块，逐一记为短读。
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() < (1+count)*slot {
		res.Truncated = true
	}

	workers := opt.Workers
	if int64(workers) > total {
		workers = int(total)
	}
	if workers < 1 {
		workers = 1
	}

	var (
		bytesR atomic.Int64
		badN   atomic.Int64
		first  atomic.Int64
		mu     sync.Mutex
		faults []Fault
	)
	first.Store(math.MaxInt64)
	segs := int64(workers)
	per := (total + segs - 1) / segs
	if per < 1 {
		per = 1
	}
	// 元信息声明但物理不存在的块也要报出来。
	missingFrom := count
	var wg sync.WaitGroup
	for w := int64(0); w < segs; w++ {
		lo := w * per
		hi := lo + per
		if hi > total {
			hi = total
		}
		if lo >= hi {
			continue
		}
		wg.Add(1)
		go func(lo, hi int64) {
			defer wg.Done()
			chunkSlots := int64(opt.ChunkSlots)
			if chunkSlots > hi-lo {
				chunkSlots = hi - lo
			}
			buf := make([]byte, chunkSlots*slot)
			cap := m.slotSize - HeaderSize
			for b := lo; b < hi; b += chunkSlots {
				e := b + chunkSlots
				if e > hi {
					e = hi
				}
				off := (b + 1) * slot // 块号从 1 起；槽位 0 是元信息
				n, err := f.ReadAt(buf[:(e-b)*slot], off)
				bytesR.Add(int64(n))
				if err != nil && !errors.Is(err, io.EOF) {
					mu.Lock()
					for k := b; k < e; k++ {
						faults = append(faults, Fault{Block: k + 1, Slot: k + 1, Kind: FaultIO, Detail: err.Error()})
					}
					mu.Unlock()
					badN.Add(e - b)
					continue
				}
				for k := b; k < e; k++ {
					rel := k - b
					start := rel * slot
					end := start + slot
					if int64(n) < end {
						end = int64(n)
						if end < start {
							end = start
						}
					}
					raw := buf[start:end]
					if cerr := checkSlot(raw, k+1, cap); cerr != nil {
						badN.Add(1)
						for {
							old := first.Load()
							if k+1 >= old || first.CompareAndSwap(old, k+1) {
								break
							}
						}
						mu.Lock()
						faults = append(faults, Fault{Block: k + 1, Slot: k + 1, Kind: cerr.Kind, Detail: cerr.Detail})
						mu.Unlock()
					}
				}
			}
		}(lo, hi)
	}
	wg.Wait()

	// 期望存在但物理缺失的块（崩溃截断场景）。
	if missingFrom > total {
		for k := total + 1; k <= missingFrom; k++ {
			badN.Add(1)
			for {
				old := first.Load()
				if k >= old || first.CompareAndSwap(old, k) {
					break
				}
			}
			faults = append(faults, Fault{Block: k, Slot: k, Kind: FaultShortRead, Detail: "块不存在（文件短于元信息）"})
		}
	}
	sort.Slice(faults, func(i, j int) bool {
		if faults[i].Block != faults[j].Block {
			return faults[i].Block < faults[j].Block
		}
		return faults[i].Kind < faults[j].Kind
	})
	res.Bad = badN.Load()
	if res.Bad > 0 {
		res.FirstBad = first.Load()
	}
	res.Faults = faults
	res.BytesRead = bytesR.Load()
	res.Elapsed = time.Since(start)
	return res, nil
}

// Locate 只做坏块定位：返回首个坏块号与结果摘要。与 Scan 使用同一
// 并行路径，坏块判定永不返回未校验内容。
func Locate(path string, opt ScanOptions) (int64, *ScanResult, error) {
	r, err := Scan(path, opt)
	if err != nil {
		return -1, nil, err
	}
	return r.FirstBad, r, nil
}

// checkSlot 校验槽位但不拷贝载荷：扫描热路径每个槽位只做一次 CRC 与
// 少量头部字段读取，不分配。
func checkSlot(raw []byte, want int64, payloadCap int) *CorruptError {
	if len(raw) < HeaderSize {
		return &CorruptError{Block: want, Kind: FaultShortRead,
			Detail: fmt.Sprintf("头部只读到 %d/%d 字节", len(raw), HeaderSize)}
	}
	if magic := uint32(raw[0]) | uint32(raw[1])<<8 | uint32(raw[2])<<16 | uint32(raw[3])<<24; magic != dataMagic {
		return &CorruptError{Block: want, Kind: FaultMagic, Detail: "数据块魔数不匹配"}
	}
	if got, exp := sumOf(raw[24:28]), sum(raw[0:24]); got != exp {
		return &CorruptError{Block: want, Kind: FaultHeaderCRC,
			Detail: fmt.Sprintf("头部 CRC %08x != %08x", got, exp)}
	}
	id := int64(uint64(raw[4]) | uint64(raw[5])<<8 | uint64(raw[6])<<16 | uint64(raw[7])<<24 |
		uint64(raw[8])<<32 | uint64(raw[9])<<40 | uint64(raw[10])<<48 | uint64(raw[11])<<56)
	plen := int(uint32(raw[12]) | uint32(raw[13])<<8 | uint32(raw[14])<<16 | uint32(raw[15])<<24)
	wsum := uint32(raw[16]) | uint32(raw[17])<<8 | uint32(raw[18])<<16 | uint32(raw[19])<<24
	if id != want {
		return &CorruptError{Block: want, Kind: FaultBlockID, Detail: fmt.Sprintf("槽位记录的块号为 %d", id)}
	}
	if plen < 0 || plen > payloadCap {
		return &CorruptError{Block: want, Kind: FaultLength,
			Detail: fmt.Sprintf("载荷长度 %d 超出上限 %d", plen, payloadCap)}
	}
	if len(raw) < HeaderSize+plen {
		return &CorruptError{Block: want, Kind: FaultShortRead,
			Detail: fmt.Sprintf("载荷只读到 %d/%d 字节", len(raw)-HeaderSize, plen)}
	}
	if got := sum(raw[HeaderSize : HeaderSize+plen]); got != wsum {
		return &CorruptError{Block: want, Kind: FaultPayloadCRC,
			Detail: fmt.Sprintf("载荷 CRC %08x != %08x", got, wsum)}
	}
	return nil
}

func sumOf(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}
