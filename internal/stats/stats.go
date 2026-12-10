// Package stats 汇总读写量与放大倍数。
//
// 所有计数走同一套分片、饱和的计数器，放大倍数从单一快照得出，
// 因此报告值与外部实测在同一口径上可对账；并发写入不丢不重，
// 累计值单调不倒退，重载饱和到 MaxInt64 而不回绕。
package stats

import "gokv/internal/ioaccount"

// Stats 是计数器集合。零值可用；方法可并发调用。
type Stats struct {
	m ioaccount.Meter
}

// Snap 是一次一致快照。
func (s *Stats) Snap() ioaccount.Snap { return s.m.Snapshot() }

// AddUser 记用户写入字节；负值视为调用错误，忽略。
func (s *Stats) AddUser(n int64) {
	if n <= 0 {
		return
	}
	_ = s.m.AddUser(n)
}

// AddDiskWrite 记磁盘写入字节；负值忽略。
func (s *Stats) AddDiskWrite(n int64) {
	if n <= 0 {
		return
	}
	_ = s.m.AddDiskWrite(n)
}

// AddDiskRead 记磁盘读取字节；负值忽略。
func (s *Stats) AddDiskRead(n int64) {
	if n <= 0 {
		return
	}
	_ = s.m.AddDiskRead(n)
}

// AddOp 记一次读或写操作，并附带本次操作的磁盘字节。
func (s *Stats) AddOp(read bool) {
	if read {
		_ = s.m.AddReadOp(1)
		return
	}
	_ = s.m.AddWriteOp(1)
}

// AddRead 记一次读操作与其磁盘字节；两者都非正时忽略。
func (s *Stats) AddRead(diskBytes int64) {
	if diskBytes <= 0 {
		return
	}
	_ = s.m.RecordRead(diskBytes)
}

// AddWrite 记一次写操作及其用户字节与磁盘字节。
// 任一参数为负说明调用方记账有误，整次调用忽略，避免半条记录。
func (s *Stats) AddWrite(userBytes, diskBytes int64) {
	if userBytes < 0 || diskBytes < 0 {
		return
	}
	if userBytes == 0 && diskBytes == 0 {
		return
	}
	_ = s.m.RecordWrite(userBytes, diskBytes)
}

// WriteAmplification 返回磁盘写除以用户写；无用户写入返回 0。
func (s *Stats) WriteAmplification() float64 { return s.Snap().WriteAmplification() }

// ReadAmplification 返回磁盘读除以读请求数；无读请求返回 0。
func (s *Stats) ReadAmplification() float64 { return s.Snap().ReadAmplification() }

// Saturated 报告是否发生过饱和，用于长跑监控。
func (s *Stats) Saturated() bool { return s.m.Saturated() }
