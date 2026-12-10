package main

import (
	"fmt"
	"time"

	gokv "gokv"
)

// BuildResult 是 build 阶段的输出。
type BuildResult struct {
	Kind      string  `json:"kind"`
	Dir       string  `json:"dir"`
	Keys      int     `json:"keys"`
	ValueLen  int     `json:"value_len"`
	FileMB    int64   `json:"file_mb"`
	ElapsedMS float64 `json:"elapsed_ms"`
	Metrics   any     `json:"metrics"`
}

func cmdBuild(args []string) error {
	fs := parseFlags("build", args)
	dir := fs.String("dir", defaultDataDir, "数据目录")
	keys := fs.Int("keys", 500000, "键数量")
	vlen := fs.Int("vallen", 96, "值字节数")
	fileMB := fs.Int64("file-mb", 64, "每个批量 SST 的目标 MB")
	cacheMB := fs.Int64("cache-mb", 32, "构建进程块缓存 MB（构建期不需要大缓存）")
	out := fs.String("out", "", "结果 JSON 输出路径（可选）")
	if err := fs.Parse(args); err != nil {
		return err
	}

	setMemoryLimitMB(256)
	opts := gokv.DefaultOptions(*dir)
	opts.BlockCacheBytes = *cacheMB << 20
	st, err := gokv.OpenWithOptions(*dir, opts)
	if err != nil {
		return err
	}

	start := time.Now()
	loader := st.NewBulkLoader(*fileMB << 20)
	for i := 0; i < *keys; i++ {
		if err := loader.Add(keyFor(i), valueFor(i, *vlen)); err != nil {
			loader.Abort()
			_ = st.Close()
			return fmt.Errorf("写入第 %d 键失败: %w", i, err)
		}
	}
	if err := loader.Finish(); err != nil {
		_ = st.Close()
		return err
	}
	elapsed := time.Since(start)
	m := st.Metrics()
	if err := st.Close(); err != nil {
		return err
	}

	res := BuildResult{
		Kind:      "build",
		Dir:       *dir,
		Keys:      *keys,
		ValueLen:  *vlen,
		FileMB:    *fileMB,
		ElapsedMS: float64(elapsed.Microseconds()) / 1000,
		Metrics:   m,
	}
	fmt.Printf("[build] keys=%d vallen=%d elapsed=%.2fs sst_files=%d sst_bytes=%.1fMB\n",
		*keys, *vlen, res.ElapsedMS/1000, m.SSTFiles, float64(m.SSTBytes)/(1<<20))
	if *out != "" {
		return writeJSON(*out, res)
	}
	return nil
}
