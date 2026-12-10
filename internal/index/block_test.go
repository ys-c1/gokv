package index

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

func TestPageCodecLeafRoundTrip(t *testing.T) {
	entries := []Entry{
		{Key: "a", Offset: 10},
		{Key: "bbbbbbbbbb", Offset: 1 << 40},
		{Key: "中文键-☃", Offset: 123456789},
	}
	page, err := encodePage(pageKindLeaf, len(entries), func(i int, buf []byte) ([]byte, error) {
		return appendKeyRecord(buf, entries[i].Key, uint64(entries[i].Offset))
	})
	if err != nil {
		t.Fatal(err)
	}
	pg, err := decodePage(page)
	if err != nil {
		t.Fatal(err)
	}
	if pg.kind != pageKindLeaf || pg.count != 3 {
		t.Fatalf("页头不对: kind=%d count=%d", pg.kind, pg.count)
	}
	for i, e := range entries {
		if got := string(pg.recordKey(i)); got != e.Key {
			t.Fatalf("key[%d] = %q want %q", i, got, e.Key)
		}
		if got := pg.recordPayload(i); got != uint64(e.Offset) {
			t.Fatalf("payload[%d] = %d want %d", i, got, e.Offset)
		}
	}
	// 二分口径：每个键都能定位到自身前驱。
	for _, e := range entries {
		idx := pg.searchPage(e.Key)
		if idx < 1 {
			t.Fatalf("search %q 越界", e.Key)
		}
		if got := string(pg.recordKey(idx - 1)); got != e.Key {
			t.Fatalf("search %q 前驱 = %q", e.Key, got)
		}
	}
	if idx := pg.searchPage("0"); idx != 0 {
		t.Fatalf("小于首键应返回 0, got %d", idx)
	}
}

func TestPageCRCDetectsCorruption(t *testing.T) {
	page, err := encodePage(pageKindLeaf, 1, func(i int, buf []byte) ([]byte, error) {
		return appendKeyRecord(buf, "k", 7)
	})
	if err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), page...)
	bad[pageHeaderSize+2] ^= 0xff // 翻转键区一个字节
	if _, err := decodePage(bad); !errors.Is(err, model.ErrCorrupt) {
		t.Fatalf("损坏页应报 ErrCorrupt, got %v", err)
	}
	if _, err := decodePage(page[:len(page)-2]); !errors.Is(err, model.ErrCorrupt) {
		t.Fatalf("截断页应报 ErrCorrupt, got %v", err)
	}
}

func TestMemStorePutReadAndMissing(t *testing.T) {
	s := NewMemStore()
	id0, err := s.PutBlock([]byte("page-0"))
	if err != nil || id0 != 0 {
		t.Fatalf("PutBlock id=%d err=%v", id0, err)
	}
	id1, _ := s.PutBlock([]byte("page-1"))
	if id1 != 1 {
		t.Fatalf("第二个块号应为 1, got %d", id1)
	}
	b, err := s.ReadBlock(0)
	if err != nil || string(b) != "page-0" {
		t.Fatalf("ReadBlock(0) = %q, %v", b, err)
	}
	if _, err := s.ReadBlock(99); !errors.Is(err, ErrBlockNotFound) {
		t.Fatalf("缺失块应返回 ErrBlockNotFound, got %v", err)
	}
	if s.ResidentBytes() != int64(len("page-0")+len("page-1")) {
		t.Fatalf("ResidentBytes=%d", s.ResidentBytes())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "blocks.idx")
	const slot = 4096
	s, err := NewFileStore(path, slot)
	if err != nil {
		t.Fatal(err)
	}
	page, err := encodePage(pageKindInternal, 2, func(i int, buf []byte) ([]byte, error) {
		keys := []string{"a", "m"}
		ids := []uint64{10, 20}
		return appendKeyRecord(buf, keys[i], ids[i])
	})
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.PutBlock(page)
	if err != nil {
		t.Fatal(err)
	}
	if id != 0 {
		t.Fatalf("块号 = %d", id)
	}
	got, err := s.ReadBlock(id)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := decodePage(got)
	if err != nil {
		t.Fatalf("文件块解码失败: %v", err)
	}
	if pg.count != 2 || string(pg.recordKey(1)) != "m" || pg.recordPayload(1) != 20 {
		t.Fatalf("文件块内容不对: count=%d", pg.count)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// 重新打开仍可读。
	s2, err := NewFileStore(path, slot)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	got2, err := s2.ReadBlock(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodePage(got2); err != nil {
		t.Fatalf("重开后解码失败: %v", err)
	}
}

func TestFileStoreRejectsOversizePage(t *testing.T) {
	s, err := NewFileStore(filepath.Join(t.TempDir(), "b"), 64)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.PutBlock(make([]byte, 65)); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("超槽位页应拒绝, got %v", err)
	}
}

func TestBlockCacheLRUEviction(t *testing.T) {
	c := NewBlockCache(100) // 字节预算
	if c == nil {
		t.Fatal("预算为正应建缓存")
	}
	c.Put(1, make([]byte, 60))
	c.Put(2, make([]byte, 60)) // 超预算，淘汰队尾 1
	if _, ok := c.Get(1); ok {
		t.Fatal("块 1 应被淘汰")
	}
	if _, ok := c.Get(2); !ok {
		t.Fatal("块 2 应在缓存中")
	}
	// 访问 2 后它移到队首；放入 3 应淘汰 2 之外……预算下 60+60 必淘汰一个。
	c.Put(3, make([]byte, 60))
	if _, ok := c.Get(2); ok {
		t.Fatal("LRU 应淘汰最久未用的块 2")
	}
	if _, ok := c.Get(3); !ok {
		t.Fatal("块 3 应在缓存中")
	}
	if c.Len() != 1 {
		t.Fatalf("缓存块数 = %d", c.Len())
	}
	var nilCache *BlockCache
	if _, ok := nilCache.Get(1); ok {
		t.Fatal("nil 缓存 Get 应安全返回 false")
	}
	nilCache.Put(1, []byte("x")) // 不应 panic
	if nilCache.Len() != 0 || nilCache.Bytes() != 0 {
		t.Fatal("nil 缓存统计应为 0")
	}
}

func TestFileStorePathIsRealFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.idx")
	s, err := NewFileStore(path, DefaultBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	if s.Path() != path {
		t.Fatalf("Path=%q", s.Path())
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("块文件应存在: %v", err)
	}
}
