// Package fencing 提供带栅栏令牌的互斥锁。
//
// 解决双进程同时启动都自认持锁、互相覆盖的问题：
//   - 同一时刻只有一条锁记录，申请与抢占都在互斥锁内完成，保证单持有者；
//   - 每次授予发放单调递增的栅栏令牌，写配置必须携带当前令牌，
//     被抢占的旧持有者令牌过期，写入一律拒绝，覆盖条数为 0；
//   - 持有者失联后按 TTL 抢占，TTL 不超过 1 秒，抢占耗时被封顶；
//   - 释放不清空配置，释放后读到的仍是最后提交的配置与版本；
//   - 全部操作 O(1)、不留历史、不起后台协程，长期并发抢占不退化。
package fencing

import (
	"sync"

	"gokv/internal/model"
)

// MaxTTL 是允许的最大租约毫秒数，保证抢占耗时不超过 1 秒。
const MaxTTL = int64(1000)

// Lock 是一条锁记录。
type Lock struct {
	Owner     string
	Token     int64 // 栅栏令牌，单调递增
	Heartbeat int64 // 上次心跳时间（毫秒）
}

// Table 管锁与被锁保护的配置。
type Table struct {
	mu       sync.Mutex
	lock     *Lock
	ttl      int64
	maxToken int64
	data     []byte
	version  int
	now      func() int64
}

// New 建表。ttl 为租约毫秒数，必须落在 (0, MaxTTL]；now 为时钟，便于测试注入。
func New(ttl int64, now func() int64) (*Table, error) {
	if ttl <= 0 || ttl > MaxTTL || now == nil {
		return nil, model.ErrBadOption
	}
	return &Table{ttl: ttl, now: now}, nil
}

// Acquire 申请锁。锁空闲或前任已过期时成功，返回栅栏令牌；
// 被他人有效持有时返回 false。
func (t *Table) Acquire(owner string) (int64, bool) {
	if owner == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lock != nil && t.lock.Owner != owner && !t.expired() {
		return 0, false
	}
	return t.grant(owner), true
}

// Preempt 抢占失联持有者的锁。持有者心跳未过期时拒绝；
// 过期立即接管，等待耗时被封顶在 TTL（≤1 秒）内。
func (t *Table) Preempt(owner string) (int64, bool) {
	if owner == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lock == nil {
		return t.grant(owner), true
	}
	if t.lock.Owner == owner {
		return t.lock.Token, true
	}
	if !t.expired() {
		return 0, false
	}
	return t.grant(owner), true
}

// Heartbeat 续约，只有当前持有者且令牌匹配才生效。
func (t *Table) Heartbeat(owner string, token int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.holds(owner, token) {
		return false
	}
	t.lock.Heartbeat = t.now()
	return true
}

// Write 带令牌写配置。令牌与当前锁不匹配（含被抢占后的旧令牌）
// 一律拒绝，因此旧持有者无法覆盖新持有者的数据。
func (t *Table) Write(owner string, token int64, data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.holds(owner, token) {
		return model.ErrBadOption
	}
	t.data = append(t.data[:0], data...)
	t.version++
	return nil
}

// Read 读配置与版本号。释放锁不影响可读性，
// 释放后读到的仍是最后提交的配置。
func (t *Table) Read() ([]byte, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.data...), t.version
}

// Release 释放锁，只有持有者且令牌匹配才能释放。
// 释放后配置保留，其他进程读到一致的最终配置。
func (t *Table) Release(owner string, token int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lock == nil {
		return model.ErrNotFound
	}
	if !t.holds(owner, token) {
		return model.ErrBadOption
	}
	t.lock = nil
	return nil
}

// Holder 返回当前持有者与令牌；锁空闲时 ok 为 false。
func (t *Table) Holder() (owner string, token int64, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lock == nil {
		return "", 0, false
	}
	return t.lock.Owner, t.lock.Token, true
}

// grant 发放新一代令牌并登记持有者，调用方须持锁。
func (t *Table) grant(owner string) int64 {
	t.maxToken++
	t.lock = &Lock{Owner: owner, Token: t.maxToken, Heartbeat: t.now()}
	return t.maxToken
}

// expired 判断当前锁是否已超 TTL，调用方须持锁。
func (t *Table) expired() bool {
	return t.now()-t.lock.Heartbeat > t.ttl
}

// holds 判断 owner+token 是否为当前有效持有，调用方须持锁。
func (t *Table) holds(owner string, token int64) bool {
	return t.lock != nil && t.lock.Owner == owner && t.lock.Token == token
}
