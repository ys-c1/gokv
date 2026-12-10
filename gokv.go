// Package gokv 是 gokv LSM 存储引擎的顶层入口。
//
// 典型用法：
//
//	st, err := gokv.Open("/var/tmp/gokv-data")
//	if err != nil { log.Fatal(err) }
//	defer st.Close()
//	if err := st.Put("k1", []byte("v1")); err != nil { ... }
//	v, err := st.Get("k1")
//
// 引擎内部使用 WAL 组提交、块式 SSTable、稀疏索引、常驻布隆过滤器、
// 字节有界 LRU 块缓存与后台分层压缩；重启后通过 MANIFEST + WAL 恢复。
package gokv

import "gokv/internal/engine"

// Options 是引擎选项（见 engine.Options）。
type Options = engine.Options

// Store 是存储引擎句柄。
type Store = engine.Store

// Metrics 是运行指标快照。
type Metrics = engine.Metrics

// DefaultOptions 返回带资源预算默认值的选项。
func DefaultOptions(dir string) *Options { return engine.DefaultOptions(dir) }

// Open 以默认选项打开（或创建）目录 dir 中的存储。
func Open(dir string) (*Store, error) {
	return engine.Open(dir, engine.DefaultOptions(dir))
}

// OpenWithOptions 以自定义选项打开。
func OpenWithOptions(dir string, opts *Options) (*Store, error) {
	if opts == nil {
		return engine.Open(dir, engine.DefaultOptions(dir))
	}
	opts.Dir = dir
	return engine.Open(dir, opts)
}
