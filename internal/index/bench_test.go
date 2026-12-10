package index

import (
	"fmt"
	"math/rand"
	"testing"
)

func benchQueries(entries []Entry, n int, seed int64) []string {
	rng := rand.New(rand.NewSource(seed))
	q := make([]string, n)
	for i := range q {
		q[i] = skewQuery(entries, rng)
	}
	return q
}

func BenchmarkFlatFind90k(b *testing.B) {
	entries := makeSkewedEntries(90000, 1)
	f := &FlatIndex{}
	for _, e := range entries {
		_ = f.Add(e.Key, e.Offset)
	}
	qs := benchQueries(entries, 4096, 2)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = f.Find(qs[i%len(qs)])
	}
}

func BenchmarkBlockTreeFindColdLeaf90k(b *testing.B) {
	entries := makeSkewedEntries(90000, 1)
	tree, err := BuildTree(entries, BuildOptions{CacheBytes: -1})
	if err != nil {
		b.Fatal(err)
	}
	defer tree.Close()
	qs := benchQueries(entries, 4096, 2)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _, _, err := tree.FindDetailed(qs[i%len(qs)])
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBlockTreeFindCachedSkew90k(b *testing.B) {
	entries := makeSkewedEntries(90000, 1)
	tree, err := BuildTree(entries, BuildOptions{CacheBytes: DefaultCacheBytes})
	if err != nil {
		b.Fatal(err)
	}
	defer tree.Close()
	qs := benchQueries(entries, 4096, 2)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _, info, err := tree.FindDetailed(qs[i%len(qs)])
		if err != nil {
			b.Fatal(err)
		}
		if info.Blocks > 3 {
			b.Fatalf("blocks=%d", info.Blocks)
		}
	}
}

func BenchmarkIndexSealedFind90k(b *testing.B) {
	ix := NewIndex(IndexOptions{AutoSealEntries: -1})
	for i := 0; i < 90000; i++ {
		if err := ix.Add(fmt.Sprintf("bench-key-%08d", i), int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	if err := ix.Seal(); err != nil {
		b.Fatal(err)
	}
	qs := make([]string, 4096)
	for i := range qs {
		qs[i] = fmt.Sprintf("bench-key-%08d", (i*7919)%90000)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = ix.Find(qs[i%len(qs)])
	}
}
