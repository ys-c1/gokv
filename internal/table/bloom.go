package table

import (
	"encoding/binary"
	"hash/crc32"
	"hash/fnv"
	"math"
)

// Bloom 是位数组布隆过滤器，使用双哈希派生 k 个位置，无逐键分配。
type Bloom struct {
	bits []uint64
	k    uint32
	n    uint64
}

// NewBloom 按预期元素数 n 与目标误判率 fpr 构造过滤器。
func NewBloom(n int, fpr float64) *Bloom {
	if n <= 0 {
		n = 1
	}
	if fpr <= 0 || fpr >= 1 {
		fpr = 0.01
	}
	// m = -n ln p / (ln2)^2；k = round((m/n) ln2)
	ln2 := math.Ln2
	mBits := int(math.Ceil(-float64(n) * math.Log(fpr) / (ln2 * ln2)))
	if mBits < 64 {
		mBits = 64
	}
	words := (mBits + 63) / 64
	k := int(math.Round(float64(mBits) / float64(n) * ln2))
	if k < 1 {
		k = 1
	}
	if k > 32 {
		k = 32
	}
	return &Bloom{bits: make([]uint64, words), k: uint32(k), n: uint64(n)}
}

func bloomHashes(key string) (uint64, uint64) {
	a := fnv.New64a()
	_, _ = a.Write([]byte(key))
	h1 := a.Sum64()
	b := fnv.New64()
	_, _ = b.Write([]byte(key))
	h2 := b.Sum64() | 1 // 保证奇数，避免 i*h2 退化
	return h1, h2
}

// Add 加入一个键。
func (b *Bloom) Add(key string) {
	h1, h2 := bloomHashes(key)
	nBits := uint64(len(b.bits) * 64)
	for i := uint32(0); i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % nBits
		b.bits[pos/64] |= 1 << uint(pos%64)
	}
	b.n++
}

// MayContain 返回 false 则键一定不存在；true 表示可能存在。
func (b *Bloom) MayContain(key string) bool {
	h1, h2 := bloomHashes(key)
	nBits := uint64(len(b.bits) * 64)
	for i := uint32(0); i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % nBits
		if b.bits[pos/64]&(1<<uint(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// Count 返回加入的元素数。
func (b *Bloom) Count() uint64 { return b.n }

// encodedLen 返回编码后的字节数（不含外层段长度）。
func (b *Bloom) encodedLen() int {
	return 4 + 4 + 8 + len(b.bits)*8 + 4 // k,n,words? 见 encode
}

// Encode 序列化为自描述字节：k(u32) n(u64) words(u32) bits(words*8) crc(u32)。
func (b *Bloom) Encode() []byte {
	words := uint32(len(b.bits))
	size := 4 + 8 + 4 + int(words)*8 + 4
	out := make([]byte, size)
	off := 0
	binary.LittleEndian.PutUint32(out[off:], b.k)
	off += 4
	binary.LittleEndian.PutUint64(out[off:], b.n)
	off += 8
	binary.LittleEndian.PutUint32(out[off:], words)
	off += 4
	for _, w := range b.bits {
		binary.LittleEndian.PutUint64(out[off:], w)
		off += 8
	}
	binary.LittleEndian.PutUint32(out[off:], crc32.ChecksumIEEE(out[:off]))
	off += 4
	return out
}

// DecodeBloom 解析 Encode 的产物。
func DecodeBloom(raw []byte) (*Bloom, error) {
	if len(raw) < 4+8+4+4 {
		return nil, errCorrupt("bloom 段过短")
	}
	k := binary.LittleEndian.Uint32(raw[0:4])
	n := binary.LittleEndian.Uint64(raw[4:12])
	words := binary.LittleEndian.Uint32(raw[12:16])
	want := 16 + int(words)*8 + 4
	if len(raw) != want {
		return nil, errCorrupt("bloom 长度不一致")
	}
	bodyEnd := want - 4
	if crc32.ChecksumIEEE(raw[:bodyEnd]) != binary.LittleEndian.Uint32(raw[bodyEnd:]) {
		return nil, errCorrupt("bloom 校验和失败")
	}
	bits := make([]uint64, words)
	off := 16
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(raw[off:])
		off += 8
	}
	if k == 0 || k > 64 {
		return nil, errCorrupt("bloom 哈希数非法")
	}
	return &Bloom{bits: bits, k: k, n: n}, nil
}
