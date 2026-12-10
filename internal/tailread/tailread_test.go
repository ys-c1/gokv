package tailread

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// 事故同构夹具：
//   - 前 headFrameCount 个 64B 载荷的普通帧（每帧 74B）；
//   - 文件最后恰好 4096 字节，由 4 个 1024B 帧组成（载荷 1014B）；
//   - “截断 4KB”即 os.Truncate 到 tailStart，最后 4 帧整体消失。
const (
	incidentTailBytes  = 4096
	incidentTailFrames = 4
	incidentFrameSize  = incidentTailBytes / incidentTailFrames // 1024
	incidentPayloadLen = incidentFrameSize - HeaderSize         // 1014
	headFrameCount     = 64
	headPayloadLen     = 64
)

type fixture struct {
	raw       []byte
	tailStart int64
	frames    []Interval // 全部帧的字节区间，顺序与写入一致
	wantHead  [][]byte
	wantTail  [][]byte
	tailQs    []Interval // 事故中的 3 个查询：尾帧 0、1、3
	tailWant  [][]byte   // 与 tailQs 一一对应的期望载荷
}

func wantTailPayload(i int) []byte {
	p := make([]byte, incidentPayloadLen)
	for j := range p {
		p[j] = byte((i*31 + j*7) & 0xff)
	}
	copy(p, fmt.Sprintf("TAIL-FRAME-%d", i))
	return p
}

func wantHeadPayload(i int) []byte {
	p := make([]byte, headPayloadLen)
	copy(p, fmt.Sprintf("head-record-%04d", i))
	marker := fmt.Sprintf("head-record-%04d", i)
	for j := len(marker); j < len(p); j++ {
		p[j] = byte(i + j*3)
	}
	return p
}

func buildFixture(tb testing.TB) *fixture {
	tb.Helper()
	f := &fixture{}
	var raw []byte
	off := 0
	for i := 0; i < headFrameCount; i++ {
		p := wantHeadPayload(i)
		frame := EncodeFrame(p)
		f.frames = append(f.frames, Interval{Start: int64(off), End: int64(off + len(frame))})
		f.wantHead = append(f.wantHead, append([]byte(nil), p...))
		raw = append(raw, frame...)
		off += len(frame)
	}
	f.tailStart = int64(len(raw))
	for i := 0; i < incidentTailFrames; i++ {
		p := wantTailPayload(i)
		frame := EncodeFrame(p)
		if len(frame) != incidentFrameSize {
			tb.Fatalf("尾帧 %d 长度 %d，期望 %d", i, len(frame), incidentFrameSize)
		}
		f.frames = append(f.frames, Interval{Start: int64(off), End: int64(off + len(frame))})
		f.wantTail = append(f.wantTail, p)
		raw = append(raw, frame...)
		off += len(frame)
	}
	if len(raw)-int(f.tailStart) != incidentTailBytes {
		tb.Fatalf("尾部布局错误：tailStart=%d len=%d", f.tailStart, len(raw))
	}
	f.raw = raw
	idxs := []int{headFrameCount + 0, headFrameCount + 1, headFrameCount + 3}
	for _, idx := range idxs {
		f.tailQs = append(f.tailQs, f.frames[idx])
	}
	f.tailWant = [][]byte{f.wantTail[0], f.wantTail[1], f.wantTail[3]}
	return f
}

func writeTempFile(tb testing.TB, name string, data []byte) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), name)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		tb.Fatalf("写临时文件失败: %v", err)
	}
	return path
}

// memFile 是并发可变的内存文件后端，用于模拟截断/并发截断与长边界循环。
type memFile struct {
	mu sync.RWMutex
	b  []byte
}

func newMemFile(b []byte) *memFile {
	return &memFile{b: append([]byte(nil), b...)}
}

func (m *memFile) ReadAt(p []byte, off int64) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if off < 0 {
		return 0, fmt.Errorf("负偏移 %d", off)
	}
	if off >= int64(len(m.b)) {
		return 0, io.EOF
	}
	n := copy(p, m.b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (m *memFile) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.b)
}

func (m *memFile) Truncate(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 {
		n = 0
	}
	if n > len(m.b) {
		n = len(m.b)
	}
	m.b = m.b[:n]
}

func rssBytes(t *testing.T) int64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skipf("无法读取 /proc/self/status: %v", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			var kb int64
			if _, err := fmt.Sscanf(fields[1], "%d", &kb); err == nil {
				return kb * 1024
			}
		}
	}
	t.Skip("/proc/self/status 中无 VmRSS")
	return 0
}

// outcomeSignature 给出一次区间读取的确定性结论签名（成功含内容哈希）。
func outcomeSignature(r *Reader, q Interval) string {
	data, err := r.ReadRange(context.Background(), q)
	if err != nil {
		var te *TruncatedError
		if errors.As(err, &te) {
			return fmt.Sprintf("trunc:%d:%d:%d:%d:%s", te.Start, te.End, te.Size, te.Have, te.Phase)
		}
		var ce *CorruptError
		if errors.As(err, &ce) {
			return "corrupt:" + ce.Reason
		}
		return "err:" + err.Error()
	}
	sum := sha256.Sum256(data)
	return "ok:" + hex.EncodeToString(sum[:])
}

func TestFrameCodecRoundTripAndReject(t *testing.T) {
	for _, n := range []int{0, 1, 10, 1000, 4096} {
		p := make([]byte, n)
		for i := range p {
			p[i] = byte(i*3 + n)
		}
		frame := EncodeFrame(p)
		got, h, err := DecodeFrame(frame)
		if err != nil {
			t.Fatalf("载荷 %d 字节编解码失败: %v", n, err)
		}
		if !bytes.Equal(got, p) || h.Length != uint32(n) {
			t.Fatalf("载荷 %d 字节往返不一致", n)
		}
	}

	bad := EncodeFrame([]byte("abc"))
	bad[0] ^= 0xff
	if _, _, err := DecodeFrame(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("魔数损坏应返回 ErrCorrupt，实际 %v", err)
	}

	bad = EncodeFrame([]byte("abc"))
	bad[HeaderSize] ^= 0xff
	if _, _, err := DecodeFrame(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("载荷翻转应 CRC 报错，实际 %v", err)
	}

	if _, _, err := DecodeFrame(bad[:5]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("帧头不完整应返回 ErrCorrupt，实际 %v", err)
	}

	bad = EncodeFrame([]byte("abc"))
	binary.BigEndian.PutUint32(bad[2:6], 999)
	if _, _, err := DecodeFrame(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("声明长度越界应返回 ErrCorrupt，实际 %v", err)
	}

	// ReadFrameAt 对魔数损坏给出带绝对偏移的 CorruptError。
	mf := newMemFile(EncodeFrame([]byte("x")))
	r := NewReader(mf, WithSizeFunc(func() (int64, error) { return int64(mf.Len()), nil }))
	mf.b[0] ^= 0xff // 直接改后端（测试单线程，无并发）
	_, _, err := r.ReadFrameAt(context.Background(), 0)
	var ce *CorruptError
	if !errors.As(err, &ce) || ce.Offset != 0 {
		t.Fatalf("应得到偏移 0 的 CorruptError，实际 %v", err)
	}
}

// TestHealthyFileAllFrames 验证完整文件逐帧读出的内容与写入一致。
func TestHealthyFileAllFrames(t *testing.T) {
	f := buildFixture(t)
	mf := newMemFile(f.raw)
	r := NewReader(mf, WithSizeFunc(func() (int64, error) { return int64(mf.Len()), nil }))
	recs, err := r.ReadFrames(context.Background(), Interval{Start: 0, End: int64(len(f.raw))})
	if err != nil {
		t.Fatalf("完整文件读取失败: %v", err)
	}
	if len(recs) != headFrameCount+incidentTailFrames {
		t.Fatalf("帧数不对: %d", len(recs))
	}
	for i := 0; i < headFrameCount; i++ {
		if !bytes.Equal(recs[i].Payload, f.wantHead[i]) {
			t.Fatalf("头帧 %d 内容与写入不一致", i)
		}
	}
	for i := 0; i < incidentTailFrames; i++ {
		got := recs[headFrameCount+i].Payload
		if !bytes.Equal(got, f.wantTail[i]) {
			t.Fatalf("尾帧 %d 内容与写入不一致（got %d 字节）", i, len(got))
		}
	}
}

// TestIncidentThreeQueriesExplicitError 复现事故：尾部截断 4KB 后，
// 3 个落在被截区间的查询必须全部得到明确的截断错误，而不是错误内容。
func TestIncidentThreeQueriesExplicitError(t *testing.T) {
	f := buildFixture(t)
	path := writeTempFile(t, "incident.bin", f.raw)
	if err := os.Truncate(path, f.tailStart); err != nil {
		t.Fatalf("截断失败: %v", err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Size() != f.tailStart {
		t.Fatalf("截断后大小应为 %d，stat=%v err=%v", f.tailStart, st, err)
	}

	r, err := OpenFile(path)
	if err != nil {
		t.Fatalf("打开文件失败: %v", err)
	}
	defer r.Close()
	ctx := context.Background()

	for i, q := range f.tailQs {
		// 帧级查询：必须失败、无记录、错误可判定。
		recs, err := r.ReadFrames(ctx, q)
		if err == nil {
			t.Fatalf("查询 q%d 应明确报错，却返回了 %d 条记录（错误内容泄漏）", i, len(recs))
		}
		if recs != nil {
			t.Fatalf("q%d 失败时记录切片必须为 nil", i)
		}
		if !errors.Is(err, ErrTruncated) {
			t.Fatalf("q%d 错误应为 ErrTruncated，实际 %v", i, err)
		}
		var te *TruncatedError
		if !errors.As(err, &te) {
			t.Fatalf("q%d 应为 *TruncatedError，实际 %T", i, err)
		}
		// ReadFrames 先读 10 字节帧头：错误定位到帧头区间 [q.Start, q.Start+10)。
		if te.Start != q.Start || te.End != q.Start+HeaderSize || te.Size != f.tailStart || te.Have != 0 {
			t.Fatalf("q%d 截断定位信息错误: %+v", i, te)
		}

		// 字节区间查询同样必须精确报错。
		data, err := r.ReadRange(ctx, q)
		if err == nil || data != nil {
			t.Fatalf("q%d ReadRange 必须返回 nil 数据与错误，data=%d err=%v", i, len(data), err)
		}
		if !errors.Is(err, ErrTruncated) {
			t.Fatalf("q%d ReadRange 错误类别错误: %v", i, err)
		}
	}

	// 截断边界之前的好帧必须原样可读（服务未被损坏区间拖垮）。
	good := f.frames[headFrameCount-1]
	recs, err := r.ReadFrames(ctx, good)
	if err != nil || len(recs) != 1 || !bytes.Equal(recs[0].Payload, f.wantHead[headFrameCount-1]) {
		t.Fatalf("边界前最后一个好帧读取异常: recs=%d err=%v", len(recs), err)
	}
}

// TestNaivePatternReturnsWrongContent 刻画事故中的旧读路径缺陷：
// 复用缓冲区、忽略短读与 EOF 时，截断区间会返回上一次读残留的错误内容；
// 本测试同时证明 tailread 的路径不会这样做。
func TestNaivePatternReturnsWrongContent(t *testing.T) {
	f := buildFixture(t)
	path := writeTempFile(t, "naive.bin", f.raw)
	if err := os.Truncate(path, f.tailStart); err != nil {
		t.Fatal(err)
	}
	nf, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer nf.Close()

	// 旧路径：一个跨查询复用的 4KiB 缓冲区，先读入健康头部制造残留。
	buf := make([]byte, incidentTailBytes)
	if n, err := nf.ReadAt(buf, 0); err != nil || n != incidentTailBytes {
		t.Fatalf("预热残留读失败 n=%d err=%v", n, err)
	}
	for i, q := range f.tailQs {
		want := f.tailWant[i]
		n, _ := nf.ReadAt(buf[:q.Len()], q.Start) // 故意忽略 n 与 EOF
		wrong := append([]byte(nil), buf[:q.Len()]...)
		if bytes.Equal(wrong, want) {
			t.Fatalf("旧路径 q%d 竟恰好读到正确内容，夹具异常", i)
		}
		t.Logf("旧路径 q%d: ReadAt 返回 n=%d/err 被忽略，实际吐出 %d 字节残留，前 8 字节 %x",
			i, n, len(wrong), wrong[:8])
	}

	// 新路径对同一文件、同一区间全部明确报错。
	r, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i, q := range f.tailQs {
		if _, err := r.ReadRange(context.Background(), q); !errors.Is(err, ErrTruncated) {
			t.Fatalf("新路径 q%d 应明确 ErrTruncated，实际 %v", i, err)
		}
	}
}

// TestGuardStrictModeAndReplicaRecovery 覆盖契约的两个分支：
// 无副本时损坏区间明确报错；有完好冗余副本时返回与写入逐字节一致的内容；
// 副本自身损坏/截断时仍然明确报错，绝不返回未验证内容。
func TestGuardStrictModeAndReplicaRecovery(t *testing.T) {
	f := buildFixture(t)
	primaryPath := writeTempFile(t, "guard-primary.bin", f.raw)
	replicaPath := writeTempFile(t, "guard-replica.bin", f.raw)
	if err := os.Truncate(primaryPath, f.tailStart); err != nil {
		t.Fatal(err)
	}
	primary, err := OpenFile(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	replica, err := OpenFile(replicaPath)
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	defer replica.Close()
	ctx := context.Background()

	// 严格模式 Guard（无副本）：与直接 Reader 相同的明确错误。
	strict := NewGuard(primary, nil)
	for i, q := range f.tailQs {
		recs, src, err := strict.QueryFrames(ctx, q)
		if !errors.Is(err, ErrTruncated) || recs != nil || src != SourceNone {
			t.Fatalf("严格模式 q%d: recs=%d src=%s err=%v", i, len(recs), src, err)
		}
	}

	// 带完好副本：3 个事故查询全部恢复为写入时的内容。
	g := NewGuard(primary, replica)
	for i, q := range f.tailQs {
		recs, src, err := g.QueryFrames(ctx, q)
		if err != nil {
			t.Fatalf("副本恢复 q%d 失败: %v", i, err)
		}
		if src != SourceReplica || len(recs) != 1 {
			t.Fatalf("q%d 来源/帧数错误: src=%s recs=%d", i, src, len(recs))
		}
		if !bytes.Equal(recs[0].Payload, f.tailWant[i]) {
			t.Fatalf("q%d 恢复内容与写入不一致", i)
		}
	}
	snap := g.Metrics().Snapshot()
	if snap.Recovered != int64(len(f.tailQs)) || snap.DamageErrors < int64(len(f.tailQs)) {
		t.Fatalf("Guard 计数错误: %+v", snap)
	}

	// 健康区间仍走主文件快路径。
	goodQ := f.frames[2]
	recs, src, err := g.QueryFrames(ctx, goodQ)
	if err != nil || src != SourcePrimary || len(recs) != 1 || !bytes.Equal(recs[0].Payload, f.wantHead[2]) {
		t.Fatalf("健康区间应走主路径且内容一致: src=%s recs=%d err=%v", src, len(recs), err)
	}

	// 副本被位损坏（CRC 不过）：必须返回明确 ErrCorrupt。
	tampered := append([]byte(nil), f.raw...)
	q0 := f.tailQs[0]
	tampered[q0.Start+HeaderSize] ^= 0xff
	tamperPath := writeTempFile(t, "tampered-replica.bin", tampered)
	tamperR, err := OpenFile(tamperPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tamperR.Close()
	gBad := NewGuard(primary, tamperR)
	_, _, err = gBad.QueryFrames(ctx, q0)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("损坏副本应导致明确 ErrCorrupt，实际 %v", err)
	}

	// 副本也被截断：保留主路径的明确截断错误。
	replicaCutPath := writeTempFile(t, "cut-replica.bin", f.raw)
	if err := os.Truncate(replicaCutPath, f.tailStart); err != nil {
		t.Fatal(err)
	}
	cutR, err := OpenFile(replicaCutPath)
	if err != nil {
		t.Fatal(err)
	}
	defer cutR.Close()
	gCut := NewGuard(primary, cutR)
	_, _, err = gCut.QueryFrames(ctx, f.tailQs[1])
	if !errors.Is(err, ErrTruncated) {
		t.Fatalf("双端截断应返回明确 ErrTruncated，实际 %v", err)
	}

	// 主路径字节可读但帧校验失败（静默位损坏），副本完好 -> 恢复正确内容。
	badPrimary := append([]byte(nil), f.raw...)
	badQ := f.frames[10]
	badPrimary[badQ.Start+HeaderSize] ^= 0xff
	badPath := writeTempFile(t, "bad-primary.bin", badPrimary)
	badR, err := OpenFile(badPath)
	if err != nil {
		t.Fatal(err)
	}
	defer badR.Close()
	goodReplica2, err := OpenFile(replicaPath)
	if err != nil {
		t.Fatal(err)
	}
	defer goodReplica2.Close()
	gSilent := NewGuard(badR, goodReplica2)
	recs, src, err = gSilent.QueryFrames(ctx, badQ)
	if err != nil || src != SourceReplica || len(recs) != 1 || !bytes.Equal(recs[0].Payload, f.wantHead[10]) {
		t.Fatalf("静默损坏应经副本恢复为一致内容: src=%s recs=%d err=%v", src, len(recs), err)
	}
}

// TestConcurrentSameIntervalConsistent 验证并发读取同一区间结果完全一致
// （健康文件内容哈希一致；截断文件错误签名一致；Guard 恢复内容一致）。
func TestConcurrentSameIntervalConsistent(t *testing.T) {
	f := buildFixture(t)
	ctx := context.Background()

	// 1) 健康真实文件：64  goroutine × 50 次同一尾帧。
	healthyPath := writeTempFile(t, "conc-healthy.bin", f.raw)
	hr, err := OpenFile(healthyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer hr.Close()
	q := f.tailQs[0]

	const goroutines = 64
	const perG = 50
	var wg sync.WaitGroup
	hashCh := make(chan string, goroutines*perG)
	errCh := make(chan error, goroutines*perG)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				recs, err := hr.ReadFrames(ctx, q)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(recs[0].Payload, f.wantTail[0]) {
					errCh <- fmt.Errorf("并发读出内容与写入不一致")
					return
				}
				sum := sha256.Sum256(recs[0].Payload)
				hashCh <- hex.EncodeToString(sum[:])
			}
		}()
	}
	wg.Wait()
	close(hashCh)
	close(errCh)
	for e := range errCh {
		t.Fatalf("并发读健康区间出错: %v", e)
	}
	first := ""
	count := 0
	for h := range hashCh {
		if first == "" {
			first = h
		} else if h != first {
			t.Fatalf("同一区间并发读取哈希不一致: %s vs %s", first, h)
		}
		count++
	}
	if count != goroutines*perG {
		t.Fatalf("完成次数 %d，期望 %d", count, goroutines*perG)
	}

	// 2) 截断文件：并发 ReadRange 的错误结论签名必须全部相同。
	cutPath := writeTempFile(t, "conc-cut.bin", f.raw)
	if err := os.Truncate(cutPath, f.tailStart); err != nil {
		t.Fatal(err)
	}
	cr, err := OpenFile(cutPath)
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	rounds := perG / 5
	sigCh := make(chan string, goroutines*rounds*len(f.tailQs))
	var wg2 sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			for i := 0; i < rounds; i++ {
				for _, qq := range f.tailQs {
					sigCh <- outcomeSignature(cr, qq)
				}
			}
		}()
	}
	wg2.Wait()
	close(sigCh)
	seen := map[string]int{}
	for s := range sigCh {
		seen[s]++
		if !strings.HasPrefix(s, "trunc:") {
			t.Fatalf("截断区间并发结果不是统一截断错误: %s", s)
		}
	}
	// 每个查询区间应有各自稳定的签名（3 个），且每个签名出现次数等于并发总次数。
	if len(seen) != len(f.tailQs) {
		t.Fatalf("截断签名种类 %d，期望 %d（可能存在竞态导致结论漂移）: %v", len(seen), len(f.tailQs), seen)
	}
	for s, n := range seen {
		if n != goroutines*rounds {
			t.Fatalf("签名 %s 出现 %d 次，期望 %d", s, n, goroutines*rounds)
		}
	}
}

// TestSLO_P99Latency 用真实文件测量事故路径的 p99，硬阈值 10ms。
func TestSLO_P99Latency(t *testing.T) {
	f := buildFixture(t)
	path := writeTempFile(t, "slo.bin", f.raw)
	if err := os.Truncate(path, f.tailStart); err != nil {
		t.Fatal(err)
	}
	r, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx := context.Background()

	// 预热（含页缓存/分支预测）。
	for i := 0; i < 200; i++ {
		_, _ = r.ReadRange(ctx, f.tailQs[i%3])
	}

	const n = 3000
	damaged := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		q := f.tailQs[i%3]
		start := time.Now()
		_, err := r.ReadRange(ctx, q)
		d := time.Since(start)
		if !errors.Is(err, ErrTruncated) {
			t.Fatalf("损坏区间必须快速返回 ErrTruncated，实际 %v", err)
		}
		damaged = append(damaged, d)
	}
	p50 := Percentile(damaged, 0.50)
	p99 := Percentile(damaged, 0.99)
	mx := maxDuration(damaged)
	t.Logf("[SLO] 损坏区间快失败 n=%d p50=%s p99=%s max=%s（预算 p99<=10ms；事故基线 p99=400ms）",
		n, p50, p99, mx)
	if p99 > 10*time.Millisecond {
		t.Fatalf("损坏区间 p99=%s 超过 10ms 预算", p99)
	}
	if mx > 100*time.Millisecond {
		t.Fatalf("单次最大延迟 %s 异常（疑似重试/扫描路径）", mx)
	}

	// 健康区间（4KiB 尾部整体）同样测量，确认正常读路径维持毫秒级以下。
	fullTail := Interval{Start: f.tailStart, End: f.tailStart + incidentTailBytes}
	healthyPath := writeTempFile(t, "slo-healthy.bin", f.raw)
	hr, err := OpenFile(healthyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer hr.Close()
	healthy := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		data, err := hr.ReadRange(ctx, fullTail)
		d := time.Since(start)
		if err != nil || len(data) != incidentTailBytes {
			t.Fatalf("健康 4K 读取异常: len=%d err=%v", len(data), err)
		}
		healthy = append(healthy, d)
	}
	hp99 := Percentile(healthy, 0.99)
	t.Logf("[SLO] 健康 4K 区间 n=%d p50=%s p99=%s max=%s（原基线 p99=2ms）",
		n, Percentile(healthy, 0.5), hp99, maxDuration(healthy))
	if hp99 > 10*time.Millisecond {
		t.Fatalf("健康区间 p99=%s 超过 10ms", hp99)
	}
}

// TestLongRun_BoundaryStabilityNoDegradation 在尾部边界上长期、反复、
// 并发地截断与读取，验证：任意切割下并发结论与单线程基准一致；
// 长跑后 p99 仍 <=10ms；无 goroutine 泄漏；RSS/堆有界且 <500MB。
func TestLongRun_BoundaryStabilityNoDegradation(t *testing.T) {
	f := buildFixture(t)
	mf := newMemFile(f.raw)
	r := NewReader(mf, WithSizeFunc(func() (int64, error) { return int64(mf.Len()), nil }))
	ctx := context.Background()

	// 1) 遍历事故切割点与尾部最后 64 字节内的每一种切割长度。
	cuts := []int{int(f.tailStart)}
	for c := len(f.raw) - 64; c <= len(f.raw); c++ {
		cuts = append(cuts, c)
	}
	for _, cut := range cuts {
		mf.Truncate(cut)
		refs := make([]string, len(f.tailQs))
		for i, q := range f.tailQs {
			refs[i] = outcomeSignature(r, q)
		}
		const g = 32
		sigCh := make(chan string, g*len(f.tailQs))
		var wg sync.WaitGroup
		for i := 0; i < g; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, q := range f.tailQs {
					sigCh <- outcomeSignature(r, q)
				}
			}()
		}
		wg.Wait()
		close(sigCh)
		wantSet := map[string]int{}
		for _, s := range refs {
			wantSet[s] += g
		}
		gotSet := map[string]int{}
		for s := range sigCh {
			gotSet[s]++
		}
		if len(gotSet) != len(wantSet) {
			t.Fatalf("cut=%d 并发结论种类 %v 与基准 %v 不一致", cut, gotSet, wantSet)
		}
		for s, n := range wantSet {
			if gotSet[s] != n {
				t.Fatalf("cut=%d 签名 %q 并发计数 %d，期望 %d（边界竞态导致结果漂移）", cut, s, gotSet[s], n)
			}
		}
	}

	// 2) 固定在事故切割状态，顺序 5000 次观察延迟趋势（无状态累积）。
	mf.Truncate(int(f.tailStart))
	const seqN = 5000
	seq := make([]time.Duration, seqN)
	for i := 0; i < seqN; i++ {
		q := f.tailQs[i%3]
		start := time.Now()
		_, err := r.ReadRange(ctx, q)
		seq[i] = time.Since(start)
		if !IsDamage(err) {
			t.Fatalf("边界状态下应持续返回损坏错误，实际 %v", err)
		}
	}
	seqP99 := Percentile(seq, 0.99)
	firstP50 := Percentile(seq[:500], 0.5)
	lastP50 := Percentile(seq[seqN-500:], 0.5)
	t.Logf("[长跑] 顺序 %d 次: p99=%s；前 500 p50=%s，后 500 p50=%s", seqN, seqP99, firstP50, lastP50)
	if seqP99 > 10*time.Millisecond {
		t.Fatalf("长跑顺序 p99=%s 超过 10ms", seqP99)
	}
	// 中位数允许调度抖动，但不允许数量级退化（旧路径会涨到数百 ms）。
	if lastP50 > firstP50*20+100*time.Microsecond {
		t.Fatalf("边界长跑中位数显著退化: first=%s last=%s", firstP50, lastP50)
	}

	// 3) 16 goroutine × 1250 = 20000 次并发边界读取，测 p99 与资源。
	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	goBefore := runtime.NumGoroutine()

	const cg = 16
	const per = 1250
	latCh := make(chan time.Duration, cg*per)
	var wg sync.WaitGroup
	for g := 0; g < cg; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				q := f.tailQs[i%3]
				start := time.Now()
				_, _ = r.ReadRange(ctx, q)
				latCh <- time.Since(start)
			}
		}()
	}
	wg.Wait()
	close(latCh)
	lats := make([]time.Duration, 0, cg*per)
	for d := range latCh {
		lats = append(lats, d)
	}
	concP99 := Percentile(lats, 0.99)
	concP50 := Percentile(lats, 0.5)

	goAfter := runtime.NumGoroutine()
	runtime.GC()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	rss := rssBytes(t)
	t.Logf("[长跑] 并发 %d 次: p50=%s p99=%s；goroutine %d->%d；HeapAlloc %dKB->%dKB；RSS=%dMB",
		len(lats), concP50, concP99, goBefore, goAfter,
		msBefore.HeapAlloc>>10, msAfter.HeapAlloc>>10, rss>>20)

	if concP99 > 10*time.Millisecond {
		t.Fatalf("并发长跑 p99=%s 超过 10ms", concP99)
	}
	if goAfter > goBefore+4 {
		t.Fatalf("goroutine 泄漏/累积: %d -> %d", goBefore, goAfter)
	}
	if msAfter.HeapAlloc > 256<<20 {
		t.Fatalf("堆常驻 %d 字节超过 256MB 自检线", msAfter.HeapAlloc)
	}
	if rss > 500<<20 {
		t.Fatalf("进程 RSS=%d 超过 500MB 上限", rss)
	}
}

// TestMemory_LargeFileOnlyTouchesRequestedRange 用 64MiB 后端证明
// Reader 不整文件载入：大文件下尾部区间读取的内存占用依然有界。
func TestMemory_LargeFileOnlyTouchesRequestedRange(t *testing.T) {
	const size = 64 << 20
	big := make([]byte, size)
	payload := make([]byte, 1000)
	for i := range payload {
		payload[i] = byte(i)
	}
	frame := EncodeFrame(payload)
	copy(big[size-len(frame):], frame)
	mf := &memFile{b: big} // 直接复用 backing array，不再拷贝一份
	r := NewReader(mf, WithSizeFunc(func() (int64, error) { return int64(mf.Len()), nil }))
	q := Interval{Start: int64(size - len(frame)), End: int64(size)}
	ctx := context.Background()
	for i := 0; i < 2000; i++ {
		recs, err := r.ReadFrames(ctx, q)
		if err != nil || len(recs) != 1 || !bytes.Equal(recs[0].Payload, payload) {
			t.Fatalf("大文件尾部帧读取异常: recs=%d err=%v", len(recs), err)
		}
	}
	rss := rssBytes(t)
	t.Logf("[内存] 64MiB 文件 + 2000 次尾部帧读取后 RSS=%dMB", rss>>20)
	if rss > 500<<20 {
		t.Fatalf("RSS=%d 超过 500MB", rss)
	}
}

func TestOptionsValidationAndPercentile(t *testing.T) {
	ctx := context.Background()
	r := NewReader(bytes.NewReader(nil))
	if _, err := r.ReadRange(ctx, Interval{Start: -1, End: 10}); !errors.Is(err, ErrBadRange) {
		t.Fatalf("负偏移应 ErrBadRange，实际 %v", err)
	}
	if _, err := r.ReadRange(ctx, Interval{Start: 10, End: 5}); !errors.Is(err, ErrBadRange) {
		t.Fatalf("起止颠倒应 ErrBadRange，实际 %v", err)
	}
	if _, err := r.ReadRange(ctx, Interval{Start: 0, End: 1}); !errors.Is(err, ErrTruncated) {
		t.Fatalf("空文件读 1 字节应 ErrTruncated，实际 %v", err)
	}

	small := NewReader(bytes.NewReader(make([]byte, 100)), WithMaxRangeBytes(10))
	if _, err := small.ReadRange(ctx, Interval{Start: 0, End: 11}); !errors.Is(err, ErrBadRange) {
		t.Fatalf("超单次上限应 ErrBadRange，实际 %v", err)
	}
	if _, err := small.ReadRange(ctx, Interval{Start: 0, End: 10}); err != nil {
		t.Fatalf("上限内读取应成功: %v", err)
	}

	if Percentile(nil, 0.99) != 0 {
		t.Fatal("空样本分位应为 0")
	}
	samples := []time.Duration{1 * time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond, 10 * time.Millisecond}
	if got := Percentile(samples, 0.99); got != 10*time.Millisecond {
		t.Fatalf("p99 期望 10ms，实际 %s", got)
	}
	if got := Percentile(samples, 0.5); got != 2*time.Millisecond {
		t.Fatalf("p50 期望 2ms（最近秩），实际 %s", got)
	}
	if SourceNone.String() != "none" || SourcePrimary.String() != "primary" || SourceReplica.String() != "replica" {
		t.Fatal("Source.String 异常")
	}
}

func TestMetricsCounters(t *testing.T) {
	frame := EncodeFrame([]byte("metrics"))
	m := NewMetrics()
	r := NewReader(bytes.NewReader(frame), WithMetrics(m))
	ctx := context.Background()
	if _, err := r.ReadRange(ctx, Interval{Start: 0, End: int64(len(frame))}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadRange(ctx, Interval{Start: 0, End: 9999}); !errors.Is(err, ErrTruncated) {
		t.Fatalf("期望截断错误，实际 %v", err)
	}
	snap := m.Snapshot()
	if snap.Reads != 1 || snap.BytesRead != int64(len(frame)) || snap.DamageErrors != 1 {
		t.Fatalf("计数错误: %+v", snap)
	}
}

// ---------- 基准：供 make bench / 人工核验 SLO ----------

func benchFixture(tb testing.TB, truncateTail bool) (*Reader, *fixture, Interval) {
	tb.Helper()
	f := buildFixture(tb)
	path := filepath.Join(tb.TempDir(), "bench.bin")
	if err := os.WriteFile(path, f.raw, 0o644); err != nil {
		tb.Fatal(err)
	}
	if truncateTail {
		if err := os.Truncate(path, f.tailStart); err != nil {
			tb.Fatal(err)
		}
	}
	r, err := OpenFile(path)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = r.Close() })
	fullTail := Interval{Start: f.tailStart, End: f.tailStart + incidentTailBytes}
	return r, f, fullTail
}

func BenchmarkReadRange_Healthy4K(b *testing.B) {
	r, _, q := benchFixture(b, false)
	ctx := context.Background()
	b.SetBytes(int64(q.Len()))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data, err := r.ReadRange(ctx, q)
		if err != nil || len(data) != incidentTailBytes {
			b.Fatalf("读取异常 len=%d err=%v", len(data), err)
		}
	}
}

func BenchmarkReadRange_TruncatedFastFail(b *testing.B) {
	r, f, _ := benchFixture(b, true)
	q := f.tailQs[0]
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := r.ReadRange(ctx, q)
		if !errors.Is(err, ErrTruncated) {
			b.Fatalf("期望快速截断错误，实际 %v", err)
		}
	}
}

func BenchmarkReadFrames_HealthyFrame(b *testing.B) {
	r, f, _ := benchFixture(b, false)
	q := f.tailQs[0]
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		recs, err := r.ReadFrames(ctx, q)
		if err != nil || len(recs) != 1 {
			b.Fatalf("帧读取异常 recs=%d err=%v", len(recs), err)
		}
	}
}

func BenchmarkConcurrentSameInterval(b *testing.B) {
	r, f, _ := benchFixture(b, false)
	q := f.tailQs[0]
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := r.ReadRange(ctx, q); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkGuardReplicaRecovery(b *testing.B) {
	f := buildFixture(b)
	primaryPath := filepath.Join(b.TempDir(), "p.bin")
	replicaPath := filepath.Join(b.TempDir(), "r.bin")
	if err := os.WriteFile(primaryPath, f.raw, 0o644); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(replicaPath, f.raw, 0o644); err != nil {
		b.Fatal(err)
	}
	if err := os.Truncate(primaryPath, f.tailStart); err != nil {
		b.Fatal(err)
	}
	pr, err := OpenFile(primaryPath)
	if err != nil {
		b.Fatal(err)
	}
	rr, err := OpenFile(replicaPath)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = pr.Close(); _ = rr.Close() })
	g := NewGuard(pr, rr)
	q := f.tailQs[0]
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		recs, src, err := g.QueryFrames(ctx, q)
		if err != nil || src != SourceReplica || len(recs) != 1 {
			b.Fatalf("恢复查询异常 src=%s recs=%d err=%v", src, len(recs), err)
		}
	}
}
