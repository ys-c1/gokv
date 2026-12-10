package memtable

import (
	"fmt"
	"sync"
	"testing"
)

// 并发写入下不出现读到半个键值：读者每次读到的值必须完整匹配
// 某一版写入（要么全 A 要么全 B），不能出现混合字节。
func TestConcurrentPutGetNoTornValue(t *testing.T) {
	tab := New(64 << 20)
	for i := 0; i < 500; i++ {
		v := make([]byte, 128)
		for b := range v {
			v[b] = 'A'
		}
		_ = tab.Put(fmt.Sprintf("k%04d", i), v)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // 写者：整段替换为全 B
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				v := make([]byte, 128)
				for b := range v {
					v[b] = 'B'
				}
				for i := 0; i < 500; i++ {
					_ = tab.Put(fmt.Sprintf("k%04d", i), v)
				}
			}
		}
	}()
	go func() { // 读者：值只能是整块 A 或整块 B
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				got := tab.Scan("k0000", "k9999")
				for _, e := range got {
					if len(e.Value) != 128 {
						t.Errorf("值长度撕裂：%d", len(e.Value))
						return
					}
					first := e.Value[0]
					for _, b := range e.Value {
						if b != first || (first != 'A' && first != 'B') {
							t.Errorf("读到半个键值：key=%s value=%q", e.Key, e.Value)
							return
						}
					}
				}
			}
		}
	}()

	// 跑够时间让 -race 有机会捕获数据竞争。
	for i := 0; i < 200; i++ {
		v := make([]byte, 128)
		for b := range v {
			v[b] = 'A'
		}
		_ = tab.Put(fmt.Sprintf("k%04d", i%500), v)
	}
	close(stop)
	wg.Wait()
}

// 返回值是拷贝：调用方改写不影响表内数据。
func TestGetValueIsCopy(t *testing.T) {
	tab := New(1024)
	_ = tab.Put("k", []byte("hello"))
	v, err := tab.Get("k")
	if err != nil {
		t.Fatal(err)
	}
	v[0] = 'X'
	again, _ := tab.Get("k")
	if string(again) != "hello" {
		t.Fatalf("返回值应与表内解耦，实为 %q", again)
	}
}
