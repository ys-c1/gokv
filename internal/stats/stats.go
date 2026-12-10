// Package stats 汇总读写量与放大倍数。
package stats

import "sync/atomic"

// Stats 是计数器集合。
type Stats struct {
	UserBytes  int64
	ReadBytes  int64
	WriteBytes int64
	Reads      int64
	Writes     int64
}

// AddUser 记用户写入字节；AddDisk 记磁盘读写字节。
func (s *Stats) AddUser(n int64)      { atomic.AddInt64(&s.UserBytes, n) }
func (s *Stats) AddDiskWrite(n int64) { atomic.AddInt64(&s.WriteBytes, n) }
func (s *Stats) AddDiskRead(n int64)  { atomic.AddInt64(&s.ReadBytes, n) }
func (s *Stats) AddOp(read bool) {
	if read {
		atomic.AddInt64(&s.Reads, 1)
		return
	}
	atomic.AddInt64(&s.Writes, 1)
}

// WriteAmplification 返回磁盘写除以用户写。
func (s *Stats) WriteAmplification() float64 {
	u := atomic.LoadInt64(&s.UserBytes)
	if u <= 0 {
		return 0
	}
	return float64(atomic.LoadInt64(&s.WriteBytes)) / float64(u)
}

// ReadAmplification 返回磁盘读除以读请求数。
func (s *Stats) ReadAmplification() float64 {
	r := atomic.LoadInt64(&s.Reads)
	if r <= 0 {
		return 0
	}
	return float64(atomic.LoadInt64(&s.ReadBytes)) / float64(r)
}
