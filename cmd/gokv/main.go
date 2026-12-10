package main

import (
	"flag"
	"fmt"
	"os"

	"gokv/internal/db"
	"gokv/internal/memtable"
	"gokv/internal/server"
	"gokv/internal/wal"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gokv <demo|serve> [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "demo":
		demo()
	case "serve":
		serve(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "unknown subcommand:", os.Args[1])
		os.Exit(2)
	}
}

func demo() {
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

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	dir := fs.String("dir", "./gokv-data", "数据目录")
	addr := fs.String("addr", ":8080", "监听地址")
	memMB := fs.Int("memtable-mb", 32, "内存表落盘阈值 (MB)")
	noSync := fs.Bool("no-sync", false, "关闭每次写 fsync（吞吐优先，崩溃可能丢尾部写）")
	_ = fs.Parse(args)

	opts := db.Options{
		MemtableBytes: *memMB << 20,
		SyncWrites:    !*noSync,
	}
	fmt.Printf("gokv serve dir=%s addr=%s memtable=%dMB sync=%v\n",
		*dir, *addr, *memMB, opts.SyncWrites)
	if err := server.ListenAndServe(*addr, *dir, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
