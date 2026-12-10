package engine

import (
	"encoding/binary"
	"sync"

	"gokv/internal/memtable"
	"gokv/internal/model"
)

// memTable 是线程安全的 memtable 包装，并为每个键保留最新序号与墓碑标记，
// 使 flush 出的 SST 记录带 Seq，归并时可跨文件判定新旧。
type memTable struct {
	mu    sync.RWMutex
	t     *memtable.Table
	seqOf map[string]uint64
	dead  map[string]bool
}

// memHardHeadroom 是 memtable 硬上限相对软目标（Options.MemtableBytes）
// 的余量：软阈值达到后由后台 flush 异步轮转，轮转完成前的少量写入不应
// 撞上底层 memtable 的 ErrFull。
const memHardHeadroom = 32 << 20

func newMemTable(softLimit int) *memTable {
	hard := softLimit + memHardHeadroom
	if hard < memHardHeadroom {
		hard = memHardHeadroom
	}
	return &memTable{
		t:     memtable.New(hard),
		seqOf: map[string]uint64{},
		dead:  map[string]bool{},
	}
}

func (m *memTable) putSeq(key string, val []byte, seq uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.t.Put(key, val); err != nil {
		return err
	}
	m.seqOf[key] = seq
	delete(m.dead, key)
	return nil
}

func (m *memTable) deleteSeq(key string, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.t.Delete(key)
	m.seqOf[key] = seq
	m.dead[key] = true
}

// get 返回值与状态：ok=true 且 dead=false 表示存活；
// dead=true 表示墓碑；两者皆 false 表示键从未出现。
func (m *memTable) get(key string) (val []byte, ok bool, dead bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.dead[key] {
		return nil, false, true
	}
	v, err := m.t.Get(key)
	if err != nil {
		return nil, false, false
	}
	return v, true, false
}

func (m *memTable) bytes() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.t.Bytes()
}

// flushRecords 返回带序号的有序记录（含墓碑）。
func (m *memTable) flushRecords() []record {
	m.mu.RLock()
	entries := m.t.Snapshot()
	seqOf := make(map[string]uint64, len(m.seqOf))
	for k, s := range m.seqOf {
		seqOf[k] = s
	}
	m.mu.RUnlock()
	out := make([]record, 0, len(entries))
	for _, e := range entries {
		out = append(out, record{Seq: seqOf[e.Key], Key: e.Key, Value: e.Value, Deleted: e.Deleted})
	}
	return out
}

// record 是引擎内部统一的带序号记录（WAL 载荷与 SST 记录同构）。
type record struct {
	Seq     uint64
	Key     string
	Value   []byte
	Deleted bool
}

// encodeRecord 编码为 17 字节头 + key + value：
// keylen u32 | vallen u32 | seq u64 | flags u8。
func encodeRecord(r record) []byte {
	buf := make([]byte, 0, 17+len(r.Key)+len(r.Value))
	var hdr [17]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(r.Value)))
	binary.LittleEndian.PutUint64(hdr[8:16], r.Seq)
	if r.Deleted {
		hdr[16] = 1
	}
	buf = append(buf, hdr[:]...)
	buf = append(buf, r.Key...)
	buf = append(buf, r.Value...)
	return buf
}

func decodeRecord(payload []byte) (record, error) {
	if len(payload) < 17 {
		return record{}, model.ErrCorrupt
	}
	kl := int(binary.LittleEndian.Uint32(payload[0:4]))
	vl := int(binary.LittleEndian.Uint32(payload[4:8]))
	seq := binary.LittleEndian.Uint64(payload[8:16])
	flags := payload[16]
	if kl < 0 || vl < 0 || 17+kl+vl > len(payload) {
		return record{}, model.ErrCorrupt
	}
	r := record{
		Seq:     seq,
		Key:     string(payload[17 : 17+kl]),
		Value:   append([]byte(nil), payload[17+kl:17+kl+vl]...),
		Deleted: flags&1 != 0,
	}
	return r, nil
}
