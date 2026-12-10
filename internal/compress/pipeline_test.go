package compress

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

// decodeAllFrames 把线帧全部解码成记录 map（key -> value 列表按顺序）。
func decodeAllFrames(t *testing.T, frames [][]byte) map[string][]byte {
	t.Helper()
	got := make(map[string][]byte)
	for fi, frame := range frames {
		b, err := DecodeBlock(frame)
		if err != nil {
			t.Fatalf("frame %d decode: %v", fi, err)
		}
		err = ForEachRecord(b.Raw, func(key, value []byte) error {
			got[string(key)] = append([]byte(nil), value...)
			return nil
		})
		if err != nil {
			t.Fatalf("frame %d records: %v", fi, err)
		}
	}
	return got
}

func TestPipelineWriteReadAll(t *testing.T) {
	sink := NewSliceSink()
	p := NewPipeline(Options{BlockTarget: 256, Shards: 4, Policy: PolicyAuto, Sink: sink})
	const n = 500
	want := make(map[string][]byte, n)
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key-%06d", i)
		v := make([]byte, 64+rng.Intn(200))
		_, _ = rng.Read(v)
		want[k] = append([]byte(nil), v...)
		if err := p.Write([]byte(k), v); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if p.Write([]byte("after-close"), []byte("x")) == nil {
		t.Fatal("Close 后写入应返回 ErrClosed")
	}
	got := decodeAllFrames(t, sink.Frames())
	if len(got) != n {
		t.Fatalf("读回键数 %d != %d（块可能按分片合并，但记录一条不少）", len(got), n)
	}
	for k, v := range want {
		if !bytes.Equal(got[k], v) {
			t.Fatalf("key %s 内容不一致", k)
		}
	}
}

func TestPipelineCountersExact(t *testing.T) {
	sink := NewSliceSink()
	p := NewPipeline(Options{BlockTarget: 1024, Shards: 2, Policy: PolicyLZ4, Sink: sink})
	const n = 1000
	var wantLogical int64
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("k%08d", i))
		v := bytes.Repeat([]byte("v"), 10+i%50)
		wantLogical += int64(len(k) + len(v))
		if err := p.Write(k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	snap := p.Metrics().Snapshot()
	if snap.Writes != n {
		t.Fatalf("Writes=%d want %d", snap.Writes, n)
	}
	if snap.LogicalBytes != wantLogical {
		t.Fatalf("LogicalBytes=%d want %d", snap.LogicalBytes, wantLogical)
	}
	if snap.FrameBytes <= snap.LogicalBytes {
		t.Fatalf("FrameBytes=%d 应大于 LogicalBytes=%d（长度前缀）", snap.FrameBytes, snap.LogicalBytes)
	}
	if snap.Blocks == 0 || snap.RawBlockBytes != snap.FrameBytes {
		t.Fatalf("块记账异常 blocks=%d raw=%d frame=%d", snap.Blocks, snap.RawBlockBytes, snap.FrameBytes)
	}
	// CompressedBytes 必须等于 sink 实际收到的帧字节合计，
	// 也等于留存/切片帧长度之和——三条独立路径对得上。
	if snap.CompressedBytes != sink.Bytes() {
		t.Fatalf("CompressedBytes=%d != sink=%d", snap.CompressedBytes, sink.Bytes())
	}
	var frameSum int64
	for _, f := range sink.Frames() {
		frameSum += int64(len(f))
	}
	if snap.CompressedBytes != frameSum {
		t.Fatalf("CompressedBytes=%d != frameSum=%d", snap.CompressedBytes, frameSum)
	}
	if snap.Errors != 0 {
		t.Fatalf("Errors=%d", snap.Errors)
	}
}

func TestPipelineConcurrentCountersAndReads(t *testing.T) {
	p := NewPipeline(Options{BlockTarget: 2048, Shards: 16, Policy: PolicyAuto, RetainBlocks: true})
	const writers = 16
	const perWriter = 4000
	var wg sync.WaitGroup
	var readOK int64
	stop := make(chan struct{})

	// 读 goroutine：持续快照已密封块并解码，任何损坏都让测试失败。
	readWg := sync.WaitGroup{}
	for r := 0; r < 4; r++ {
		readWg.Add(1)
		go func(r int) {
			defer readWg.Done()
			rng := rand.New(rand.NewSource(int64(r) + 1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				frames := p.SnapshotFrames()
				if len(frames) == 0 {
					continue
				}
				f := frames[rng.Intn(len(frames))]
				b, err := DecodeBlock(f)
				if err != nil {
					t.Errorf("并发读块解码失败: %v", err)
					return
				}
				if err := ForEachRecord(b.Raw, func(key, value []byte) error {
					atomic.AddInt64(&readOK, 1)
					return nil
				}); err != nil {
					t.Errorf("并发读记录失败: %v", err)
					return
				}
			}
		}(r)
	}

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(wid) + 100))
			buf := make([]byte, 128)
			for i := 0; i < perWriter; i++ {
				k := fmt.Sprintf("w%02d-k%08d", wid, i)
				_, _ = rng.Read(buf)
				if err := p.Write([]byte(k), buf); err != nil {
					t.Errorf("writer %d write %d: %v", wid, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	readWg.Wait()

	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	snap := p.Metrics().Snapshot()
	wantWrites := int64(writers * perWriter)
	if snap.Writes != wantWrites {
		t.Fatalf("并发后 Writes=%d want %d（计数不正确）", snap.Writes, wantWrites)
	}
	if snap.Errors != 0 {
		t.Fatalf("并发写入出现 %d 个错误", snap.Errors)
	}
	// 最终全量核对：留存帧里一条记录不少、全部可解码。
	frames := p.SnapshotFrames()
	var totalRecords int64
	for _, f := range frames {
		b, err := DecodeBlock(f)
		if err != nil {
			t.Fatal(err)
		}
		n, err := CountRecords(b.Raw)
		if err != nil {
			t.Fatal(err)
		}
		totalRecords += int64(n)
	}
	if totalRecords != wantWrites {
		t.Fatalf("块内记录总数=%d want %d", totalRecords, wantWrites)
	}
	if atomic.LoadInt64(&readOK) == 0 {
		t.Fatal("并发读者没有读到任何记录")
	}
}

func TestPipelineIncompressibleBoundaryPassthrough(t *testing.T) {
	sink := NewSliceSink()
	p := NewPipeline(Options{BlockTarget: 4096, Shards: 4, Policy: PolicyAuto, Sink: sink})
	rng := rand.New(rand.NewSource(99))
	const n = 20000
	buf := make([]byte, 256)
	for i := 0; i < n; i++ {
		_, _ = rng.Read(buf) // 高熵载荷
		k := fmt.Sprintf("rnd-%08d", i)
		if err := p.Write([]byte(k), buf); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	snap := p.Metrics().Snapshot()
	if snap.FallbackRaw == 0 || snap.CodecNone != snap.Blocks {
		t.Fatalf("高熵边界应全部直通：blocks=%d none=%d fallback=%d lz4=%d",
			snap.Blocks, snap.CodecNone, snap.FallbackRaw, snap.CodecLZ4)
	}
	// 直通后线帧只比原始块多帧头，压缩率约 1，绝不能因硬压而膨胀/退化。
	overhead := snap.CompressedBytes - snap.RawBlockBytes
	if overhead > snap.Blocks*blockHeader+int64(snap.Blocks)*8 {
		t.Fatalf("直通开销异常：compressed=%d raw=%d", snap.CompressedBytes, snap.RawBlockBytes)
	}
	// 全部记录仍可完整读回。
	got := decodeAllFrames(t, sink.Frames())
	if len(got) != n {
		t.Fatalf("读回 %d != %d", len(got), n)
	}
}

type discardSink struct{}

func (discardSink) WriteFrame([]byte) error { return nil }

func TestPipelineRejectsEmptyKeyAndOversize(t *testing.T) {
	p := NewPipeline(DefaultOptions())
	defer p.Close()
	if err := p.Write(nil, []byte("v")); err == nil {
		t.Fatal("空 key 应报错")
	}
	big := make([]byte, MaxBlockRaw+1)
	if err := p.Write([]byte("k"), big); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("超大 value 应返回 ErrTooLarge，got %v", err)
	}
}
