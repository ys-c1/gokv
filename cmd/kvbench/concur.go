package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	gokv "gokv"
	"gokv/internal/model"
)

// ConcurResult 是并发正确性阶段结果。
type ConcurResult struct {
	Kind             string      `json:"kind"`
	Dir              string      `json:"dir"`
	DurationMS       float64     `json:"duration_ms"`
	Writers          int         `json:"writers"`
	Readers          int         `json:"readers"`
	Keys             int         `json:"keys"`
	WriteOps         int64       `json:"write_ops"`
	ReadOps          int64       `json:"read_ops"`
	GoodReads        int64       `json:"good_reads"`
	BadValues        int64       `json:"bad_values"`
	NotFound         int64       `json:"not_found"`
	UnexpectedErrors int64       `json:"unexpected_errors"`
	WriteErrors      int64       `json:"write_errors"`
	RestartMismatch  int64       `json:"restart_mismatches"`
	Latency          Percentiles `json:"read_latency"`
	RSSPeakKB        int64       `json:"rss_peak_kb"`
	IO               any         `json:"io"`
	FirstBad         string      `json:"first_bad,omitempty"`
}

func concurKey(gki int) string { return fmt.Sprintf("c%04d", gki) }

// concurValue 生成 64 字节自校验值：头部含 writer/全局键号/序列号，
// 末尾 4 字节 CRC 覆盖前 60 字节。撕裂、串键、缓冲区复用错误都会被检出。
func concurValue(wid, gki, seq int64) []byte {
	v := make([]byte, 64)
	header := fmt.Appendf(nil, "GOKV-CONCUR w=%02d k=%04d s=%08d", wid, gki, seq)
	copy(v, header)
	binary.LittleEndian.PutUint32(v[60:64], crc32.ChecksumIEEE(v[:60]))
	return v
}

func parseConcurValue(v []byte) (wid, gki, seq int64, ok bool) {
	if len(v) != 64 {
		return 0, 0, 0, false
	}
	if binary.LittleEndian.Uint32(v[60:64]) != crc32.ChecksumIEEE(v[:60]) {
		return 0, 0, 0, false
	}
	var w, k, s int64
	if _, err := fmt.Sscanf(string(v[:60]), "GOKV-CONCUR w=%02d k=%04d s=%08d", &w, &k, &s); err != nil {
		return 0, 0, 0, false
	}
	return w, k, s, true
}

type syncString struct{ v atomic.Value }

func (s *syncString) store(v string) { s.v.Store(v) }
func (s *syncString) load() string {
	if x := s.v.Load(); x != nil {
		return x.(string)
	}
	return ""
}

func cmdConcur(args []string) error {
	fs := parseFlags("concur", args)
	dir := fs.String("dir", "/var/tmp/gokv-p95-concur", "并发测试数据目录（会被重建）")
	duration := fs.Duration("duration", 12*time.Second, "并发持续时长")
	writers := fs.Int("writers", 8, "写 goroutine 数（每个独占一组键）")
	readers := fs.Int("readers", 16, "读 goroutine 数")
	keys := fs.Int("keys", 200, "键总数（必须能被 writers 整除）")
	cacheMB := fs.Int64("cache-mb", 64, "块缓存 MB")
	out := fs.String("out", "", "结果 JSON 路径")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *keys%*writers != 0 {
		return fmt.Errorf("keys(%d) 必须能被 writers(%d) 整除", *keys, *writers)
	}
	kpw := *keys / *writers

	setMemoryLimitMB(384)
	rssPeakPtr, stopRSS := startRSSSampler(20 * time.Millisecond)
	defer stopRSS()

	_ = os.RemoveAll(*dir)
	opts := gokv.DefaultOptions(*dir)
	opts.BlockCacheBytes = *cacheMB << 20
	st, err := gokv.OpenWithOptions(*dir, opts)
	if err != nil {
		return err
	}

	// 预置全部键的初始版本。
	for gki := 0; gki < *keys; gki++ {
		owner := gki / kpw
		if err := st.Put(concurKey(gki), concurValue(int64(owner), int64(gki), 0)); err != nil {
			return err
		}
	}

	stop := make(chan struct{})
	timer := time.NewTimer(*duration)
	go func() {
		select {
		case <-timer.C:
			close(stop)
		case <-stop:
			timer.Stop()
		}
	}()

	var wg sync.WaitGroup
	var writeOps, readOps, goodReads, badValues, notFound, unexpErr, writeErr atomic.Int64
	var firstBad syncString
	readerLats := make([][]int64, *readers)

	// 每个 writer 独占 kpw 个键；finalVals 只由属主 writer 在加入 WaitGroup
	// 等待结束后读取，无数据竞争。
	finalVals := make([][]byte, *keys)
	for wid := 0; wid < *writers; wid++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + wid)))
			seqs := make([]int64, kpw)
			for {
				select {
				case <-stop:
					return
				default:
				}
				j := rng.Intn(kpw)
				gki := wid*kpw + j
				seqs[j]++
				v := concurValue(int64(wid), int64(gki), seqs[j])
				if err := st.Put(concurKey(gki), v); err != nil {
					writeErr.Add(1)
					continue
				}
				writeOps.Add(1)
				finalVals[gki] = append([]byte(nil), v...)
			}
		}(wid)
	}

	for rid := 0; rid < *readers; rid++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(2000 + rid)))
			// 蓄水池采样：长跑下不全量保留延迟，避免压测工具自身抬高 RSS。
			const reservoir = 20000
			lats := make([]int64, 0, reservoir)
			var seen int64
			for {
				select {
				case <-stop:
					readerLats[rid] = lats
					return
				default:
				}
				gki := rng.Intn(*keys)
				t0 := time.Now()
				v, err := st.Get(concurKey(gki))
				ns := time.Since(t0).Nanoseconds()
				seen++
				if len(lats) < reservoir {
					lats = append(lats, ns)
				} else if j := rng.Int63n(seen); j < reservoir {
					lats[j] = ns
				}
				readOps.Add(1)
				if err != nil {
					if errors.Is(err, model.ErrNotFound) {
						notFound.Add(1)
					} else {
						unexpErr.Add(1)
						firstBad.store(fmt.Sprintf("gki=%d err=%v", gki, err))
					}
					continue
				}
				w, k, _, ok := parseConcurValue(v)
				if !ok || w != int64(gki/kpw) || k != int64(gki) {
					badValues.Add(1)
					if firstBad.load() == "" {
						firstBad.store(fmt.Sprintf("gki=%d value=%q parse_ok=%v w=%d k=%d", gki, v, ok, w, k))
					}
					continue
				}
				goodReads.Add(1)
			}
		}(rid)
	}

	wg.Wait()
	// 让定时器 goroutine 收尾。
	time.Sleep(50 * time.Millisecond)

	ioBeforeClose := st.Metrics().IO
	if err := st.Close(); err != nil {
		return err
	}
	st2, err := gokv.OpenWithOptions(*dir, opts)
	if err != nil {
		return err
	}
	var restartMismatch int64
	for gki := 0; gki < *keys; gki++ {
		v, err := st2.Get(concurKey(gki))
		if err != nil {
			restartMismatch++
			if firstBad.load() == "" {
				firstBad.store(fmt.Sprintf("restart gki=%d get err=%v", gki, err))
			}
			continue
		}
		if !bytes.Equal(v, finalVals[gki]) {
			restartMismatch++
			if firstBad.load() == "" {
				firstBad.store(fmt.Sprintf("restart gki=%d 值不一致", gki))
			}
		}
	}
	ioAfter := st2.Metrics().IO
	rssHWM := readRSSHWMKB()
	rssPeakVal := rssPeakPtr.Load()
	stopRSS()
	if err := st2.Close(); err != nil {
		return err
	}

	lat := make([]int64, 0, (*readers)*20000)
	for _, l := range readerLats {
		lat = append(lat, l...)
	}
	res := ConcurResult{
		Kind:             "concur",
		Dir:              *dir,
		DurationMS:       float64(*duration) / 1e6,
		Writers:          *writers,
		Readers:          *readers,
		Keys:             *keys,
		WriteOps:         writeOps.Load(),
		ReadOps:          readOps.Load(),
		GoodReads:        goodReads.Load(),
		BadValues:        badValues.Load(),
		NotFound:         notFound.Load(),
		UnexpectedErrors: unexpErr.Load(),
		WriteErrors:      writeErr.Load(),
		RestartMismatch:  restartMismatch,
		Latency:          percentiles(lat),
		RSSPeakKB:        rssPeakVal,
		IO:               map[string]any{"before_close": ioBeforeClose, "after_reopen": ioAfter},
		FirstBad:         firstBad.load(),
	}
	fmt.Printf("[concur] %.0fs writers=%d readers=%d writeOps=%d readOps=%d good=%d bad=%d notfound=%d unexpErr=%d writeErr=%d restartMismatch=%d p99=%.3fms rssHWM=%dKB\n",
		res.DurationMS/1000, *writers, *readers, res.WriteOps, res.ReadOps, res.GoodReads,
		res.BadValues, res.NotFound, res.UnexpectedErrors, res.WriteErrors, res.RestartMismatch,
		float64(res.Latency.P99)/1e6, rssHWM)
	if res.FirstBad != "" {
		fmt.Println("[concur] 首个异常:", res.FirstBad)
	}
	if *out != "" {
		return writeJSON(*out, res)
	}
	return nil
}
