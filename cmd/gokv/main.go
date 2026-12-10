// gokv demo：通过完整引擎（WAL + 内存表 + SSTable + 压缩）演示
// 可靠写入、重启恢复与配额保护。
package main

import (
	"errors"
	"fmt"
	"os"

	"gokv/internal/db"
	"gokv/internal/model"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gokv demo [dir]")
		os.Exit(2)
	}
	dir := os.Args[1]
	d, err := db.Open(dir, db.Options{
		MemTableBytes: 256 << 10,
		MaxBytes:      4 << 20,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("key-%03d", i)
		if err := d.Put(k, []byte(fmt.Sprintf("value-%03d", i))); err != nil {
			if errors.Is(err, model.ErrNoSpace) {
				fmt.Println("空间不足，写入被明确拒绝：", err)
				break
			}
			fmt.Fprintln(os.Stderr, "put:", err)
			os.Exit(1)
		}
	}
	if err := d.Delete("key-000"); err != nil {
		fmt.Fprintln(os.Stderr, "delete:", err)
		os.Exit(1)
	}
	v, err := d.Get("key-001")
	fmt.Printf("key-001 => %s (err=%v)\n", v, err)
	if _, err := d.Get("key-000"); errors.Is(err, model.ErrNotFound) {
		fmt.Println("key-000 已删除，符合预期")
	}
	fmt.Printf("stats: %+v\n", d.Stats())
}
