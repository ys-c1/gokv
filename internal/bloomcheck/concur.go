package bloomcheck

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/bloom"
	"gokv/internal/model"
)

// FilteredKV 是“布隆过滤器 + 最新值表”的并发安全点查 KV，用来验证
// 工单要求的“并发写入时读到的值一致”。
//
// 线性化顺序由同一把 RWMutex 保证：Put 在写锁内先 Add 过滤器位、
// 再发布值；Get 在读锁内先查过滤器再查值表。因此：
//   - 已发布的键不可能被过滤器误判为不存在（Add 先于值发布，且同一锁）；
//   - 每次读到的值都是某次完整 Put 写入的字节副本，不会读到撕裂值；
//   - 并发覆盖写时，读可能看到旧版本或新版本，但永远看到一个已提交版本。
type FilteredKV struct {
	mu   sync.RWMutex
	vals map[string][]byte
	f    *bloom.Filter
}

// NewFilteredKV 用给定过滤器建 KV。
func NewFilteredKV(f *bloom.Filter) *FilteredKV {
	return &FilteredKV{vals: make(map[string][]byte), f: f}
}

// Put 写入键值（值会被拷贝）。
func (k *FilteredKV) Put(key string, val []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.f.Add(key)
	k.vals[key] = append([]byte(nil), val...)
}

// Get 读取键值副本；过滤器阴性或键不存在返回 model.ErrNotFound。
func (k *FilteredKV) Get(key string) ([]byte, error) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if !k.f.MayContain(key) {
		return nil, model.ErrNotFound
	}
	v, ok := k.vals[key]
	if !ok {
		return nil, model.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

// ConcurrencyResult 是并发读写一致性场景的实测结果。
type ConcurrencyResult struct {
	DurationSeconds float64 `json:"duration_seconds"`
	Writers         int     `json:"writers"`
	Readers         int     `json:"readers"`
	Keys            int     `json:"keys"`
	Puts            int64   `json:"puts"`
	Reads           int64   `json:"reads"`
	ExpectedMisses  int64   `json:"expected_misses"`  // 查不存在键的合法 404
	BadValues       int64   `json:"bad_values"`       // 值格式/归属不对
	MissingExisting int64   `json:"missing_existing"` // 已预置键却返回 NotFound
	UnexpectedErrs  int64   `json:"unexpected_errors"`
	ReadP99MS       float64 `json:"read_p99_ms"`
	ReadMaxMS       float64 `json:"read_max_ms"`
	Consistent      bool    `json:"consistent"`
}

// RunConcurrency 跑 duration 秒的并发覆盖写 + 并发读校验。
// 每个键预置 v0；写者用每键单调版本号写自描述值
// "ck:%04d-v<version>"，读者校验值的键前缀与版本号合法。
func RunConcurrency(duration time.Duration, writers, readers, keyCount int) ConcurrencyResult {
	f, err := bloom.NewForFPR(keyCount*4+1024, 0.01)
	if err != nil {
		panic(err) // 参数由本函数固定，不会失败
	}
	kv := NewFilteredKV(f)
	vers := make([]atomic.Int64, keyCount)
	for k := 0; k < keyCount; k++ {
		kv.Put(concurKey(k), []byte(fmt.Sprintf("ck:%04d-v0", k)))
	}

	var puts, reads, misses, bad, missing, unexpected atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup

	writerFn := func(id int) {
		defer wg.Done()
		rnd := rand.New(rand.NewSource(int64(id + 1)))
		buf := make([]byte, 0, 32)
		for {
			select {
			case <-stop:
				return
			default:
			}
			k := rnd.Intn(keyCount)
			v := vers[k].Add(1)
			buf = buf[:0]
			buf = append(buf, fmt.Sprintf("ck:%04d-v%d", k, v)...)
			kv.Put(concurKey(k), buf)
			puts.Add(1)
		}
	}

	// 每个读者一个有界延迟样本环，避免高 QPS 下内存膨胀。
	const ringCap = 20000
	type readerState struct {
		samples []time.Duration
		idx     int
	}
	states := make([]*readerState, readers)
	for r := range states {
		states[r] = &readerState{samples: make([]time.Duration, ringCap)}
	}

	readerFn := func(id int) {
		defer wg.Done()
		rnd := rand.New(rand.NewSource(int64(id + 1000)))
		st := states[id]
		for {
			select {
			case <-stop:
				return
			default:
			}
			var key string
			existing := rnd.Float64() < 0.85
			k := rnd.Intn(keyCount)
			if existing {
				key = concurKey(k)
			} else {
				key = fmt.Sprintf("nope:%09d", rnd.Intn(keyCount*10))
			}
			start := time.Now()
			val, gerr := kv.Get(key)
			lat := time.Since(start)
			if st.idx < ringCap {
				st.samples[st.idx] = lat
				st.idx++
			} else {
				st.samples[st.idx%ringCap] = lat
				st.idx++
			}
			reads.Add(1)

			if !existing {
				if gerr == model.ErrNotFound {
					misses.Add(1)
				} else if gerr != nil {
					unexpected.Add(1)
				}
				continue
			}
			if gerr == model.ErrNotFound {
				missing.Add(1)
				continue
			}
			if gerr != nil {
				unexpected.Add(1)
				continue
			}
			// 校验自描述值：前缀必须是本键，版本号必须是已发布过的版本。
			var gotK, gotV int
			if _, perr := fmt.Sscanf(string(val), "ck:%d-v%d", &gotK, &gotV); perr != nil || gotK != k || gotV < 0 || int64(gotV) > vers[k].Load() {
				bad.Add(1)
			}
		}
	}

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go writerFn(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go readerFn(r)
	}
	time.Sleep(duration)
	close(stop)
	wg.Wait()

	// 合并样本算分位（环内是最近 ringCap 个样本，足够代表稳态）。
	var all []time.Duration
	for _, st := range states {
		n := st.idx
		if n > ringCap {
			n = ringCap
		}
		all = append(all, st.samples[:n]...)
	}
	latStats := StatsFromDurations(all)

	res := ConcurrencyResult{
		DurationSeconds: duration.Seconds(),
		Writers:         writers,
		Readers:         readers,
		Keys:            keyCount,
		Puts:            puts.Load(),
		Reads:           reads.Load(),
		ExpectedMisses:  misses.Load(),
		BadValues:       bad.Load(),
		MissingExisting: missing.Load(),
		UnexpectedErrs:  unexpected.Load(),
		ReadP99MS:       latStats.P99MS,
		ReadMaxMS:       latStats.MaxMS,
	}
	res.Consistent = res.BadValues == 0 && res.MissingExisting == 0 && res.UnexpectedErrs == 0
	return res
}

func concurKey(k int) string { return fmt.Sprintf("ck:%04d", k) }
