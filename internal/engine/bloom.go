package engine

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

// Bloom 是可序列化的位集布隆过滤器（双哈希，Kirsch-Mitzenmacher 派生）。
// 固定位集：插入只置位，因此对已插入键永远不会假阴性；负载过高时
// 假阳性率上升，只会多读一个块，不影响正确性。
type Bloom struct {
	bits []uint64
	n    int
	k    int
}

const bloomMagic = "EBL1"

// newBloom 按预期键数与目标误判率分配位集。
func newBloom(estN int, fpr float64) *Bloom {
	if estN <= 0 {
		estN = 1
	}
	if fpr <= 0 || fpr >= 1 {
		fpr = 0.01
	}
	m := int(math.Ceil(-float64(estN) * math.Log(fpr) / (math.Ln2 * math.Ln2)))
	if m < 64 {
		m = 64
	}
	words := (m + 63) / 64
	k := int(math.Round(float64(words*64) / float64(estN) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return &Bloom{bits: make([]uint64, words), n: 0, k: k}
}

func bloomHashes(key string) (uint64, uint64) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	h1 := h.Sum64()
	h2 := splitMix64(h1 ^ 0x9e3779b97f4a7c15)
	return h1, h2
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// Add 插入一个键。
func (b *Bloom) Add(key string) {
	h1, h2 := bloomHashes(key)
	m := uint64(len(b.bits) * 64)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % m
		b.bits[pos>>6] |= 1 << (pos & 63)
	}
	b.n++
}

// MayContain 返回 false 表示键一定不存在；true 表示可能存在。
func (b *Bloom) MayContain(key string) bool {
	h1, h2 := bloomHashes(key)
	m := uint64(len(b.bits) * 64)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % m
		if b.bits[pos>>6]&(1<<(pos&63)) == 0 {
			return false
		}
	}
	return true
}

// Count 返回插入次数。
func (b *Bloom) Count() int { return b.n }

// Marshal 序列化为自描述字节。
func (b *Bloom) Marshal() []byte {
	size := len(bloomMagic) + 12 + len(b.bits)*8
	out := make([]byte, 0, size)
	out = append(out, bloomMagic...)
	var hdr [12]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(b.n))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(b.k))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(b.bits)))
	out = append(out, hdr[:]...)
	var w [8]byte
	for _, word := range b.bits {
		binary.LittleEndian.PutUint64(w[:], word)
		out = append(out, w[:]...)
	}
	return out
}

// unmarshalBloom 反序列化；格式损坏返回错误。
func unmarshalBloom(p []byte) (*Bloom, error) {
	if len(p) < len(bloomMagic)+12 || string(p[:4]) != bloomMagic {
		return nil, errors.New("engine: 布隆块魔数损坏")
	}
	n := int(binary.LittleEndian.Uint32(p[4:8]))
	k := int(binary.LittleEndian.Uint32(p[8:12]))
	words := int(binary.LittleEndian.Uint32(p[12:16]))
	if k <= 0 || k > 64 || words <= 0 || words > (1<<28) {
		return nil, errors.New("engine: 布隆参数非法")
	}
	need := 16 + words*8
	if len(p) < need {
		return nil, errors.New("engine: 布隆数据截断")
	}
	b := &Bloom{bits: make([]uint64, words), n: n, k: k}
	for i := 0; i < words; i++ {
		b.bits[i] = binary.LittleEndian.Uint64(p[16+i*8:])
	}
	return b, nil
}
