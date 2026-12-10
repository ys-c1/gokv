// Package server 给 db 引擎包一层 HTTP 接口。
package server

import (
	"encoding/json"
	"io"
	"net/http"

	"gokv/internal/db"
	"gokv/internal/model"
)

// Handler 返回键值服务的 HTTP 处理器。
func Handler(d *db.DB) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := d.Get(r.PathValue("key"))
		if err == model.ErrNotFound {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := d.Put(r.PathValue("key"), body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if err := d.Delete(r.PathValue("key")); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		tables, walBytes, memBytes := d.Stats()
		n, _ := d.Count()
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"tables": tables, "wal_bytes": walBytes, "mem_bytes": memBytes, "keys": n,
		})
	})
	return mux
}

// ListenAndServe 先完成恢复再对外服务：Open 有界（毫秒级索引加载 +
// 小段 WAL 重放），监听开始即可读，启动窗口内读失败率趋近于零。
func ListenAndServe(addr, dir string, opts db.Options) error {
	d, err := db.Open(dir, opts)
	if err != nil {
		return err
	}
	defer d.Close()
	srv := &http.Server{Addr: addr, Handler: Handler(d)}
	return srv.ListenAndServe()
}
