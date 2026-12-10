package fencing

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// fakeClock 是可手动推进的时钟。
type fakeClock struct{ t int64 }

func (c *fakeClock) now() int64       { return c.t }
func (c *fakeClock) advance(ms int64) { c.t += ms }

func TestSingleHolder(t *testing.T) {
	clk := &fakeClock{t: 1000}
	tb, err := New(500, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	tokA, ok := tb.Acquire("a")
	if !ok {
		t.Fatal("a 应获得锁")
	}
	if _, ok := tb.Acquire("b"); ok {
		t.Fatal("b 不应同时获得锁")
	}
	if _, ok := tb.Preempt("b"); ok {
		t.Fatal("a 心跳未过期，b 不应抢占成功")
	}
	owner, tok, ok := tb.Holder()
	if !ok || owner != "a" || tok != tokA {
		t.Fatalf("持有者应为 a：%v %v %v", owner, tok, ok)
	}
}

// TestNoOverwrite 复现双进程同时启动各写 1200 条的场景：
// 旧持有者被抢占后，其全部写入必须被拒绝，覆盖条数为 0。
func TestNoOverwrite(t *testing.T) {
	clk := &fakeClock{t: 0}
	tb, err := New(MaxTTL, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	tokA, ok := tb.Acquire("a")
	if !ok {
		t.Fatal("a 应获得锁")
	}
	// a 失联（不再心跳），b 在 TTL 后抢占。
	clk.advance(MaxTTL + 1)
	tokB, ok := tb.Preempt("b")
	if !ok {
		t.Fatal("a 已过期，b 应抢占成功")
	}
	if tokB <= tokA {
		t.Fatal("栅栏令牌应单调递增")
	}
	overwrites := 0
	for i := 0; i < 1200; i++ {
		if err := tb.Write("a", tokA, []byte(fmt.Sprintf("a-%d", i))); err == nil {
			overwrites++
		}
	}
	if overwrites != 0 {
		t.Fatalf("旧持有者写入应全部被拒，实际成功 %d 条", overwrites)
	}
	for i := 0; i < 1200; i++ {
		if err := tb.Write("b", tokB, []byte(fmt.Sprintf("b-%d", i))); err != nil {
			t.Fatalf("新持有者写入失败：%v", err)
		}
	}
	data, ver := tb.Read()
	if ver != 1200 {
		t.Fatalf("版本应为 1200，实际 %d", ver)
	}
	if string(data) != "b-1199" {
		t.Fatalf("最终配置应来自 b，实际 %q", data)
	}
}

// TestPreemptWithinOneSecond 验证抢占耗时被封顶在 1 秒内。
func TestPreemptWithinOneSecond(t *testing.T) {
	clk := &fakeClock{t: 0}
	tb, err := New(MaxTTL, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tb.Acquire("a"); !ok {
		t.Fatal("a 应获得锁")
	}
	// 恰好 TTL 时刻不可抢，TTL+1 即可抢，等待耗时 ≤ 1 秒。
	clk.advance(MaxTTL)
	if _, ok := tb.Preempt("b"); ok {
		t.Fatal("未超 TTL 不应可抢")
	}
	start := clk.now()
	clk.advance(1)
	if _, ok := tb.Preempt("b"); !ok {
		t.Fatal("超过 TTL 应可抢")
	}
	if d := clk.now() - start; d > MaxTTL {
		t.Fatalf("抢占耗时 %dms 超过 1 秒", d)
	}
	if _, err := New(MaxTTL+1, clk.now); err != model.ErrBadOption {
		t.Fatal("TTL 超过 1 秒应被拒绝")
	}
}

// TestReadConsistentAfterRelease 验证释放后读到的配置一致。
func TestReadConsistentAfterRelease(t *testing.T) {
	clk := &fakeClock{t: 0}
	tb, _ := New(MaxTTL, clk.now)
	tokA, _ := tb.Acquire("a")
	if err := tb.Write("a", tokA, []byte("cfg-v1")); err != nil {
		t.Fatal(err)
	}
	if err := tb.Release("a", tokA); err != nil {
		t.Fatal(err)
	}
	data, ver := tb.Read()
	if string(data) != "cfg-v1" || ver != 1 {
		t.Fatalf("释放后应读到一致配置，实际 %q v%d", data, ver)
	}
	// 非持有者释放、过期令牌释放均应报错。
	if err := tb.Release("a", tokA); err != model.ErrNotFound {
		t.Fatal("重复释放应报不存在")
	}
	tokB, ok := tb.Acquire("b")
	if !ok {
		t.Fatal("释放后 b 应能获得锁")
	}
	if err := tb.Release("a", tokA); err != model.ErrBadOption {
		t.Fatal("旧令牌释放应被拒绝")
	}
	data, ver = tb.Read()
	if string(data) != "cfg-v1" || ver != 1 {
		t.Fatalf("换主后未写入前配置应不变，实际 %q v%d", data, ver)
	}
	_ = tb.Release("b", tokB)
}

// TestConcurrentExclusive 并发抢占边界压测：互斥不破坏、
// 版本数与成功写入数严格相等、长期运行无退化。
func TestConcurrentExclusive(t *testing.T) {
	tb, err := New(MaxTTL, func() int64 { return time.Now().UnixMilli() })
	if err != nil {
		t.Fatal(err)
	}
	var inCritical atomic.Int32
	var writes atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			owner := fmt.Sprintf("p%d", id)
			for i := 0; i < 500; i++ {
				tok, ok := tb.Acquire(owner)
				if !ok {
					if tok, ok = tb.Preempt(owner); !ok {
						continue
					}
				}
				// 持有者不主动失联，TTL=1s 内不会被抢，临界区必须互斥。
				if !inCritical.CompareAndSwap(0, 1) {
					t.Error("临界区被并发进入，出现双持有")
					return
				}
				if err := tb.Write(owner, tok, []byte(owner)); err == nil {
					writes.Add(1)
				}
				inCritical.Store(0)
				_ = tb.Release(owner, tok)
			}
		}(g)
	}
	wg.Wait()
	_, ver := tb.Read()
	if int64(ver) != writes.Load() {
		t.Fatalf("版本数 %d 与成功写入数 %d 不一致，存在覆盖", ver, writes.Load())
	}
}
