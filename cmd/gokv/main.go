package main

import (
	"fmt"
	"os"

	"gokv/internal/memtable"
	"gokv/internal/wal"
)

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "snapshot" {
		runSnapshotDemo()
		return
	}
	runLegacyDemo()
}

// runLegacyDemo 是仓库最初的 memtable + WAL 最小演示，行为保持不变。
func runLegacyDemo() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gokv demo|snapshot")
		os.Exit(2)
	}
	m := memtable.New(1 << 20)
	for i := 0; i < 5; i++ {
		_ = m.Put(fmt.Sprintf("k%02d", i), []byte("v"))
	}
	fmt.Println("entries", m.Len(), "bytes", m.Bytes())

	w, err := wal.Create("/tmp/gokv.wal")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = w.Append([]byte("hello"))
	_ = w.Sync()
	fmt.Println("wal size", w.Size())
	_ = w.Close()
}
