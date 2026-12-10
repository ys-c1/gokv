package rebuild

import (
	"bytes"
	"errors"
	"hash/crc32"
	"testing"
	"time"
)

// makeBlocks 生成 n 个等长、确定性、彼此不同的块。
func makeBlocks(n, size int, seed byte) [][]byte {
	blocks := make([][]byte, n)
	for i := 0; i < n; i++ {
		b := make([]byte, size)
		for j := 0; j < size; j++ {
			b[j] = seed + byte(i*17) + byte(j*31) + byte(j>>3) + byte((j>>11)*i)
		}
		blocks[i] = b
	}
	return blocks
}

func TestEncodeRequiresEqualLengths(t *testing.T) {
	if _, err := Encode([][]byte{[]byte("a"), []byte("bb")}); err == nil {
		t.Fatal("长度不一致的块必须报错")
	}
	var le *LengthError
	if _, err := Encode([][]byte{[]byte("a"), []byte("bb")}); !errors.As(err, &le) {
		t.Fatalf("应返回 *LengthError，实际 %T %v", err, err)
	}
	if _, err := Encode(nil); !errors.Is(err, ErrEmptyGroup) {
		t.Fatalf("空条带应返回 ErrEmptyGroup，实际 %v", err)
	}
}

// TestAcceptance_BlockLengthBoundaries 覆盖块长度到达各类边界时的行为：
// 0（空块）、1、8 字节字边界两侧、扇区 4096 两侧、64KiB 分块边界两侧、
// 1MiB 附近。快速字路径与逐字节参照实现必须与原始块逐字节一致。
func TestAcceptance_BlockLengthBoundaries(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 4095, 4096, 4097, 65535, 65536, 65537, 1 << 20, 1<<20 + 1}
	const n = 4
	for _, size := range sizes {
		size := size
		t.Run("size="+itoa(size), func(t *testing.T) {
			originals := makeBlocks(n, size, 0x5A)
			g, err := Encode(originals)
			if err != nil {
				t.Fatalf("Encode size=%d: %v", size, err)
			}
			if g.Size != size || len(g.Parity) != size {
				t.Fatalf("条带尺寸错误 size=%d parity=%d", size, len(g.Parity))
			}
			for miss := 0; miss < n; miss++ {
				got, err := g.Rebuild(miss)
				if err != nil {
					t.Fatalf("Rebuild(%d) size=%d: %v", miss, size, err)
				}
				if !bytes.Equal(got, originals[miss]) {
					t.Fatalf("快速重建块 %d size=%d 与原始不一致 (got=%d want=%d)", miss, size, len(got), len(originals[miss]))
				}
				slow, err := SlowRebuild(g, miss)
				if err != nil {
					t.Fatalf("SlowRebuild(%d): %v", miss, err)
				}
				if !bytes.Equal(slow, originals[miss]) {
					t.Fatalf("逐字节参照块 %d size=%d 与原始不一致", miss, size)
				}
				b, err := g.RebuildVerified(miss)
				if err != nil {
					t.Fatalf("RebuildVerified(%d) size=%d: %v", miss, size, err)
				}
				if b.Sum != g.Checksum[miss] || b.Sum != crc32.ChecksumIEEE(originals[miss]) {
					t.Fatalf("CRC 校验值错误 miss=%d size=%d", miss, size)
				}
			}
			// 空长度时返回的是空切片而非 nil/报错，后续追加/异或不异常。
			if size == 0 {
				got, err := g.Rebuild(0)
				if err != nil || got == nil || len(got) != 0 {
					t.Fatalf("空块边界行为异常 got=%v err=%v", got, err)
				}
			}
		})
	}
}

// itoa 避免在测试里引入 strconv 的小封装。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestAcceptance_FourBlocksIncident 完整复现题述事故并验证修复：
// 4 块条带、单块损坏；旧的别名式重建产出 4 块中恰有 3 块不一致；
// 新实现 Restore 产出的 4 块与原始数据逐字节一致且 CRC 全部对得上。
func TestAcceptance_FourBlocksIncident(t *testing.T) {
	const n = 4
	const size = 1 << 16 // 64KiB，含非平凡尾部
	const bad = 1

	originals := makeBlocks(n, size, 0x33)
	g, err := Encode(originals)
	if err != nil {
		t.Fatal(err)
	}

	// 事故对照：旧实现（共享缓冲别名）在同一健康条带上重建全部 4 块。
	buggy := BuggyAliasRebuildAll(g)
	if len(buggy) != n {
		t.Fatalf("旧实现应产出 %d 块，实际 %d", n, len(buggy))
	}
	mismatch := 0
	for i := 0; i < n; i++ {
		if !bytes.Equal(buggy[i], originals[i]) {
			mismatch++
		}
	}
	if mismatch != 3 {
		t.Fatalf("事故对照应复现 4 块中 3 块不一致，实际 %d 块不一致", mismatch)
	}
	// 四个结果共享底层数组是别名根因的直接证据。
	if &buggy[0][0] != &buggy[1][0] || &buggy[1][0] != &buggy[2][0] {
		t.Fatal("旧实现的四个结果应共享同一底层数组")
	}

	// 注入单块损坏：坏槽内容被整体翻转（长度不变，模拟位腐烂/误写）。
	for j := range g.Data[bad] {
		g.Data[bad][j] ^= 0xFF
	}
	if crc32.ChecksumIEEE(g.Data[bad]) == g.Checksum[bad] {
		t.Fatal("损坏注入后 CRC 应与原始校验不同")
	}

	// 修复路径：恢复完整 4 块。
	restored, err := g.Restore(bad)
	if err != nil {
		t.Fatalf("Restore 应通过校验，实际错误：%v", err)
	}
	if len(restored) != n {
		t.Fatalf("应恢复 %d 块，实际 %d", n, len(restored))
	}
	for i := 0; i < n; i++ {
		if !bytes.Equal(restored[i], originals[i]) {
			t.Fatalf("恢复块 %d 与原始不一致", i)
		}
		if crc32.ChecksumIEEE(restored[i]) != g.Checksum[i] {
			t.Fatalf("恢复块 %d CRC 校验失败", i)
		}
	}
	// 恢复结果之间不得共享底层数组（别名问题不得复现）。
	if &restored[0][0] == &restored[1][0] || &restored[1][0] == &restored[2][0] {
		t.Fatal("恢复出的块不得共享底层数组")
	}

	// 单独重建坏块并走校验门禁。
	b, err := g.RebuildVerified(bad)
	if err != nil {
		t.Fatalf("RebuildVerified: %v", err)
	}
	if !bytes.Equal(b.Data, originals[bad]) || !VerifyBlock(b) {
		t.Fatal("坏块重建结果未通过校验")
	}
}

// TestRebuildInvalidArguments 覆盖所有非法输入，要求明确报错而非 panic
// 或返回错误内容。
func TestRebuildInvalidArguments(t *testing.T) {
	blocks := makeBlocks(3, 16, 1)
	g, err := Encode(blocks)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Rebuild(-1); !errors.Is(err, ErrBadIndex) {
		t.Fatalf("负下标应 ErrBadIndex， got %v", err)
	}
	if _, err := g.Rebuild(3); !errors.Is(err, ErrBadIndex) {
		t.Fatalf("越界下标应 ErrBadIndex， got %v", err)
	}
	var nilGroup *Group
	if _, err := nilGroup.Rebuild(0); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("nil 组应 ErrInvalidGroup， got %v", err)
	}
	badParity := &Group{Size: 4, Data: makeBlocks(2, 4, 1), Parity: []byte("short")}
	if _, err := badParity.Rebuild(0); !errors.Is(err, ErrLength) {
		t.Fatalf("冗余长度错误应 ErrLength， got %v", err)
	}
	badSurvivor := &Group{
		Size:   4,
		Data:   [][]byte{make([]byte, 4), make([]byte, 3)}, // miss=0 时块 1 是完好块且长度错
		Parity: make([]byte, 4),
	}
	if _, err := badSurvivor.Rebuild(0); !errors.Is(err, ErrLength) {
		t.Fatalf("完好块长度错误应 ErrLength， got %v", err)
	}
	if _, err := Encode([][]byte{{1, 2}, {1}}); !errors.Is(err, ErrLength) {
		t.Fatalf("Encode 不等长应 ErrLength， got %v", err)
	}
}

// TestChecksumFailureIsExplicit 验证冗余本身损坏时，重建数学结果虽然
// 可算出，但 CRC 门禁必须明确报错（绝不把错误内容当正确结果）。
func TestChecksumFailureIsExplicit(t *testing.T) {
	g, err := Encode(makeBlocks(4, 64, 9))
	if err != nil {
		t.Fatal(err)
	}
	g.Parity[0] ^= 0xFF // 冗余块损坏
	b, err := g.RebuildVerified(0)
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("冗余损坏应触发 ErrChecksum， got %v", err)
	}
	if b.Data == nil {
		t.Fatal("校验失败时仍应返回重建字节供取证")
	}
	if _, err := g.Restore(0); !errors.Is(err, ErrChecksum) {
		t.Fatalf("Restore 应返回 ErrChecksum， got %v", err)
	}
	var ce *ChecksumError
	if !errors.As(err, &ce) {
		t.Fatalf("应可断言 *ChecksumError， got %T", err)
	}
}

// TestGateRebuildUnder10Seconds 在每块数 MiB 的条带上测量重建耗时，
// 门禁 10 秒（题述事故为 90 秒）。默认 4MiB/块，可用环境变量
// REBUILD_UNIT_MB 调大；流式大尺度耗时门禁在 cmd/rebuildverify 与
// TestGateMeasuredSubprocess 中执行。
func TestGateRebuildUnder10Seconds(t *testing.T) {
	mb := envInt("REBUILD_UNIT_MB", 4)
	size := mb << 20
	g, err := Encode(makeBlocks(4, size, 0x77))
	if err != nil {
		t.Fatal(err)
	}
	// 预热一次，避免把分配/GC 抖动计入。
	if _, err := g.RebuildVerified(0); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	b, err := g.RebuildVerified(3)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("重建失败：%v", err)
	}
	if !VerifyBlock(b) {
		t.Fatal("重建校验未通过")
	}
	t.Logf("内存路径重建 4 块 x %dMiB 的第 4 块：%s（处理约 %dMiB 读）",
		mb, elapsed, mb*4)
	if elapsed > 10*time.Second {
		t.Fatalf("重建耗时 %s 超过 10s 门禁", elapsed)
	}
}

func BenchmarkRebuildFastWordXOR(b *testing.B) {
	g, err := Encode(makeBlocks(4, 1<<20, 1))
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(4 << 20) // 每轮读取冗余 + 3 个幸存块
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := g.Rebuild(1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRebuildSlowBytewise(b *testing.B) {
	g, err := Encode(makeBlocks(4, 1<<20, 1))
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(4 << 20)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := SlowRebuild(g, 1); err != nil {
			b.Fatal(err)
		}
	}
}
