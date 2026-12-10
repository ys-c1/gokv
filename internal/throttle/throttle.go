// Package throttle 做写入限速与前台让路。
package throttle

import "gokv/internal/model"

// Limiter 是令牌桶。
type Limiter struct {
	rate  int
	burst int
	toks  int
}

// New 建限速器。
func New(rate, burst int) (*Limiter, error) {
	if rate <= 0 || burst <= 0 {
		return nil, model.ErrBadOption
	}
	return &Limiter{rate: rate, burst: burst, toks: burst}, nil
}

// Allow 判断能否通过，n 为消费令牌数。
func (l *Limiter) Allow(n int) bool {
	if n <= 0 || n > l.burst {
		return false
	}
	if l.toks < n {
		return false
	}
	l.toks -= n
	return true
}

// Refill 按 tick 补充令牌。
func (l *Limiter) Refill(tick int) {
	if tick <= 0 {
		return
	}
	l.toks += tick * l.rate
	if l.toks > l.burst {
		l.toks = l.burst
	}
}

// Tokens 返回当前令牌数。
func (l *Limiter) Tokens() int { return l.toks }
