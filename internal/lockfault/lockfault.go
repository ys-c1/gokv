// Package lockfault 注入过期锁与双持有。
package lockfault

// Lock 是一条锁记录。
type Lock struct {
	Owner     string
	Heartbeat int
	Seq       int
}

// Expire 把心跳置零，模拟持有者失联。
func Expire(l Lock) Lock {
	l.Heartbeat = 0
	return l
}

// Stealable 判断是否可被抢占：心跳为 0 或序号更旧。
func Stealable(l Lock, now, ttl int) bool {
	if l.Heartbeat == 0 {
		return true
	}
	return now-l.Heartbeat > ttl
}

// DoubleHold 判断两条锁记录是否同时认为自己有效。
func DoubleHold(a, b Lock, now, ttl int) bool {
	if a.Owner == b.Owner {
		return false
	}
	return !Stealable(a, now, ttl) && !Stealable(b, now, ttl)
}
