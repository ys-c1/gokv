package versionkv

import (
	"sync"

	"gokv/internal/model"
)

// NaiveVersion 是被永久保留的一个历史版本。
type NaiveVersion struct {
	Seq     int64
	Value   []byte
	Deleted bool
}

// NaiveStore 忠实复现题面中的故障实现：
//
//	每次 Put/Delete 都向 key 的版本链追加一条记录，
//	没有任何压缩、淘汰或墓碑清理；map 本身也从不删除 key。
//
// 于是：
//   - 常驻内存 ≈ 初始键空间 + 累计写入次数 × 单版本 footprint，
//     反复覆盖轮数越多越接近线性膨胀（300MB → 1.8GB）；
//   - Delete 只追加一个 Deleted 墓碑，版本链只增不减，占用不回收；
//   - Get 从链尾向前扫描到第一个可见版本，链长随覆盖轮数增长，
//     叠加堆膨胀与 GC 压力，读延迟从 1ms 退化到 25ms。
//
// 该类型只用于验收程序的“故障复现 / 前后对照”，禁止作为生产实现。
type NaiveStore struct {
	mu            sync.Mutex
	versions      map[string][]*NaiveVersion
	versionCount  int64
	retainedBytes int64 // Σ 所有保留版本的 len(key)+len(value/墓碑键)
}

// NewNaive 创建一个空的故障实现。
func NewNaive() *NaiveStore {
	return &NaiveStore{versions: make(map[string][]*NaiveVersion)}
}

// Put 追加一个新版本并返回其全局序号。旧版本全部保留。
func (n *NaiveStore) Put(key string, value []byte) int64 {
	cp := make([]byte, len(value))
	copy(cp, value)

	n.mu.Lock()
	defer n.mu.Unlock()
	n.versionCount++
	seq := n.versionCount
	n.versions[key] = append(n.versions[key], &NaiveVersion{Seq: seq, Value: cp})
	n.retainedBytes += int64(len(key)) + int64(len(cp))
	return seq
}

// Delete 追加一个墓碑；既有版本与键索引都不释放。
func (n *NaiveStore) Delete(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.versionCount++
	n.versions[key] = append(n.versions[key], &NaiveVersion{Seq: n.versionCount, Deleted: true})
	n.retainedBytes += int64(len(key))
}

// Get 沿版本链从新到旧找第一个未删除版本。
// 链长 = 该键经历的写/删次数，扫描成本随覆盖轮数线性增长。
func (n *NaiveStore) Get(key string) ([]byte, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	vs := n.versions[key]
	for i := len(vs) - 1; i >= 0; i-- {
		v := vs[i]
		if v.Deleted {
			return nil, model.ErrNotFound
		}
		out := make([]byte, len(v.Value))
		copy(out, v.Value)
		return out, nil
	}
	return nil, model.ErrNotFound
}

// NaiveStats 是故障实现的保留量快照。
type NaiveStats struct {
	Keys           int   // map 中的键数（删除后仍在）
	Versions       int64 // 累计追加的版本/墓碑总数
	RetainedBytes  int64 // 记账的保留字节
	MaxChainLength int   // 最长版本链
}

// Stats 返回保留量与最长链。
func (n *NaiveStore) Stats() NaiveStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	st := NaiveStats{Keys: len(n.versions), Versions: n.versionCount, RetainedBytes: n.retainedBytes}
	for _, vs := range n.versions {
		if len(vs) > st.MaxChainLength {
			st.MaxChainLength = len(vs)
		}
	}
	return st
}

// ChainLength 返回单个键的版本链长度（诊断用）。
func (n *NaiveStore) ChainLength(key string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.versions[key])
}
