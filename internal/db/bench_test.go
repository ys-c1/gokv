package db

import (
	"fmt"
	"path/filepath"
	"testing"
)

func BenchmarkPut(b *testing.B) {
	d, err := Open(filepath.Join(b.TempDir(), "db"), Options{
		MemTableBytes: 1 << 20,
		MaxBytes:      1 << 30,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.Put(fmt.Sprintf("bench-%08d", i), []byte("0123456789abcdef")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	d, err := Open(filepath.Join(b.TempDir(), "db"), Options{
		MemTableBytes: 1 << 20,
		MaxBytes:      1 << 30,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	const n = 10_000
	for i := 0; i < n; i++ {
		if err := d.Put(fmt.Sprintf("bench-%06d", i), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Get(fmt.Sprintf("bench-%06d", i%n)); err != nil {
			b.Fatal(err)
		}
	}
}
