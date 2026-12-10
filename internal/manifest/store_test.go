package manifest

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"gokv/internal/model"
)

// seedIncident 在 root 下构造与工单同构的现场：
// 磁盘有 26 个稳定文件 + 2 个日志前缀里缺失的在用文件 live-00/01；
// 日志一致前缀有 32 条 add（26 keep + 6 个已在磁盘删除的 del-00..05），
// 尾部留半条帧。返回磁盘真值与关键名字集合。
func seedIncident(t *testing.T, root string) (diskTruth map[string][]byte, ghosts, live []string) {
	t.Helper()
	filesDir := filepath.Join(root, "files")
	if err := os.MkdirAll(filesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	diskTruth = map[string][]byte{}
	writeFile := func(name string, size int, marker string) []byte {
		b := make([]byte, size)
		for i := range b {
			b[i] = byte((i*31 + size + len(name)) & 0xff)
		}
		copy(b, []byte(marker))
		if err := os.WriteFile(filepath.Join(filesDir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
		diskTruth[name] = b
		return b
	}

	var frames []byte
	seq := int64(0)
	addLog := func(name string, size int64) {
		seq++
		fr, err := EncodeFrame(Record{Seq: seq, Op: OpAdd, Level: 0, Name: name, Bytes: size})
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, fr...)
	}

	for i := 0; i < 26; i++ {
		name := fmt.Sprintf("keep-%02d", i)
		size := 256 + i*128 + (i%7)*37
		writeFile(name, size, fmt.Sprintf("KEEP-%02d", i))
		addLog(name, int64(size))
	}
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("del-%02d", i)
		size := 512 + i*256
		b := make([]byte, size)
		copy(b, []byte(fmt.Sprintf("GHOST-%02d", i)))
		// 数据面已经删除：先写后删，模拟删除操作已落盘。
		if err := os.WriteFile(filepath.Join(filesDir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(filesDir, name)); err != nil {
			t.Fatal(err)
		}
		addLog(name, int64(size)) // 但删除编辑随尾批一起半写丢失，前缀里只有 add
		ghosts = append(ghosts, name)
	}
	for i := 0; i < 2; i++ {
		name := fmt.Sprintf("live-%02d", i)
		size := 4096 + i*2048
		writeFile(name, size, fmt.Sprintf("LIVE-%02d", i))
		live = append(live, name)
		// 这两个 add 属于崩溃时的尾批，日志里不存在可解析记录。
	}

	// 尾部半条记录：把一条完整帧只写一半。
	half, err := EncodeFrame(Record{Seq: seq + 1, Op: OpAdd, Name: "live-02", Bytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	frames = append(frames, half[:len(half)/2]...)
	if err := os.WriteFile(filepath.Join(root, "manifest.log"), frames, 0o644); err != nil {
		t.Fatal(err)
	}
	return diskTruth, ghosts, live
}

func namesOf(metas []FileMeta) []string {
	out := make([]string, 0, len(metas))
	for _, m := range metas {
		out = append(out, m.Name)
	}
	sort.Strings(out)
	return out
}

// 不开启对账时，打开只做半记录截断 + 前缀重放，状态停在“上一个一致状态”：
// 32 个条目（含 6 个幽灵），半记录被丢弃。
func TestOpenTornTailRecoversToLastConsistentState(t *testing.T) {
	root := t.TempDir()
	_, ghosts, _ := seedIncident(t, root)

	s, rep, err := OpenStore(root, WithReconcile(false))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !rep.TornTail || rep.TornReason != "short-payload" {
		t.Fatalf("应报告半记录，rep=%+v", rep)
	}
	if rep.Replayed != 32 || rep.HealingEdits != 0 {
		t.Fatalf("应重放 32 条前缀记录，rep=%+v", rep)
	}
	list := namesOf(s.List())
	if len(list) != 32 {
		t.Fatalf("一致状态应有 32 个清单条目，got %d", len(list))
	}
	for _, g := range ghosts {
		if _, ok := s.Lookup(g); !ok {
			t.Fatalf("最后一致状态应仍含幽灵 %s（对账尚未执行）", g)
		}
	}
	if _, ok := s.Lookup("live-00"); ok {
		t.Fatal("尾批丢失的 live-00 不应出现在纯日志恢复状态")
	}
	// 半记录已从磁盘日志截掉。
	st, err := LoadJournal(s.JournalPath())
	if err != nil {
		t.Fatal(err)
	}
	if st.Torn != nil {
		t.Fatalf("截断后日志不应再有尾部损坏：%+v", st.Torn)
	}
}

// 完整恢复 + 对账后，清单与磁盘真值逐文件、逐字节一致。
func TestOpenReconcileFixesSixGhostsAndTwoMissing(t *testing.T) {
	root := t.TempDir()
	truth, ghosts, live := seedIncident(t, root)

	s, rep, err := OpenStore(root) // 默认开启对账
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(rep.Adopted) != 2 || fmt.Sprint(rep.Adopted) != fmt.Sprint(live) {
		t.Fatalf("应补登 2 个在用文件 %v，got %v", live, rep.Adopted)
	}
	if len(rep.Evicted) != 6 || fmt.Sprint(rep.Evicted) != fmt.Sprint(ghosts) {
		t.Fatalf("应剔除 6 个幽灵 %v，got %v", ghosts, rep.Evicted)
	}
	if rep.HealingEdits != 8 || rep.JournalRecordsAfter != 40 {
		t.Fatalf("补偿编辑应为 8，日志总记录 40，rep=%+v", rep)
	}

	list := s.List()
	if len(list) != len(truth) {
		t.Fatalf("清单文件数 %d != 磁盘 %d", len(list), len(truth))
	}
	for name, want := range truth {
		got, err := s.ReadFile(name)
		if err != nil {
			t.Fatalf("读取在用文件 %s 失败：%v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("文件 %s 内容不一致", name)
		}
	}
	for _, g := range ghosts {
		if _, err := s.ReadFile(g); err == nil {
			t.Fatalf("幽灵文件 %s 不应再能从清单读到", g)
		} else if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("幽灵 %s 应返回 ErrNotFound，got %v", g, err)
		}
	}
	u, err := s.Usage()
	if err != nil {
		t.Fatal(err)
	}
	if u.ManifestFiles != u.DiskFiles || u.ManifestBytes != u.DiskBytes || u.DriftBytes != 0 {
		t.Fatalf("占用应对账一致：%+v", u)
	}
	if u.DriftFileEquiv > 1 {
		t.Fatalf("占用偏差文件当量 %.3f 超过 1", u.DriftFileEquiv)
	}
}

// 多轮重启：每一轮都重新打开磁盘状态，列表哈希必须恒定，
// 且第二轮起不再产生补偿编辑（不漂移）。
func TestRepeatedRestartsAreDeterministic(t *testing.T) {
	root := t.TempDir()
	truth, _, _ := seedIncident(t, root)

	canonical := ""
	for round := 0; round < 10; round++ {
		s, rep, err := OpenStore(root)
		if err != nil {
			t.Fatalf("round %d open: %v", round, err)
		}
		h := s.StateHash()
		if round == 0 {
			canonical = h
			if rep.HealingEdits != 8 {
				t.Fatalf("首轮应有 8 条补偿，got %d", rep.HealingEdits)
			}
		} else {
			if h != canonical {
				t.Fatalf("round %d 列表哈希漂移：%s != %s", round, h, canonical)
			}
			if rep.HealingEdits != 0 || len(rep.Adopted) != 0 || len(rep.Evicted) != 0 {
				t.Fatalf("round %d 不应再对账出分歧：%+v", round, rep)
			}
			if rep.TornTail {
				t.Fatalf("round %d 半记录应已在首轮清除", round)
			}
		}
		// 每轮都能读到全部磁盘文件且内容正确。
		for name, want := range truth {
			got, err := s.ReadFile(name)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("round %d 文件 %s 读取异常 err=%v", round, name, err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPutRemoveLifecycleAndUsage(t *testing.T) {
	root := t.TempDir()
	s, rep, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rep.Replayed != 0 || rep.HealingEdits != 0 {
		t.Fatalf("空目录恢复报告异常：%+v", rep)
	}
	data := bytes.Repeat([]byte("abcdefgh"), 100) // 800 字节
	if err := s.PutFile("new.sst", data); err != nil {
		t.Fatal(err)
	}
	if err := s.PutFile("new.sst", data); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("重复新增应 ErrBadOption，got %v", err)
	}
	got, err := s.ReadFile("new.sst")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("读回内容错误 err=%v", err)
	}
	u, _ := s.Usage()
	if u.ManifestFiles != 1 || u.DiskFiles != 1 || u.ManifestBytes != 800 || u.DiskBytes != 800 {
		t.Fatalf("新增后占用统计错误：%+v", u)
	}
	if err := s.RemoveFile("new.sst"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadFile("new.sst"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("删除后应 NotFound，got %v", err)
	}
	if err := s.RemoveFile("missing.sst"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("删除不存在应 NotFound，got %v", err)
	}
	// 重开后删除已持久化，清单为空且不再对账出分歧。
	s.Close()
	s2, rep2, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(s2.List()) != 0 || rep2.HealingEdits != 0 {
		t.Fatalf("删除应持久化：list=%v rep=%+v", s2.List(), rep2)
	}
}

func TestReadFileRejectsUnsafeName(t *testing.T) {
	s, _, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.ReadFile("../etc/passwd"); err != ErrUnsafeName {
		t.Fatalf("穿越名应被拒绝，got %v", err)
	}
}

// 并发 Put/List/Read 不应触发 data race（用 -race 跑）。
func TestConcurrentStoreAccess(t *testing.T) {
	root := t.TempDir()
	s, _, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				name := fmt.Sprintf("c-%d-%03d.sst", g, i)
				if err := s.PutFile(name, []byte(name)); err != nil {
					t.Errorf("put %s: %v", name, err)
					return
				}
				_ = s.List()
				_ = s.StateHash()
				if _, err := s.ReadFile(name); err != nil {
					t.Errorf("read %s: %v", name, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if len(s.List()) != 400 {
		t.Fatalf("应有 400 个并发写入文件，got %d", len(s.List()))
	}
}
