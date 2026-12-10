package engine

import (
	"encoding/binary"
	"hash/crc32"
	"sort"

	"gokv/internal/sstable"
)

func binaryLittleEndianUint32(b []byte) uint32 { return binary.LittleEndian.Uint32(b) }

func crc32IEEE(b []byte) uint32 { return crc32.ChecksumIEEE(b) }

func sortRecords(recs []record) {
	sort.Slice(recs, func(i, j int) bool { return recs[i].Key < recs[j].Key })
}

// toSSTRecords 把引擎记录转为 sstable.Record。
func toSSTRecords(recs []record) []sstable.Record {
	out := make([]sstable.Record, len(recs))
	for i, r := range recs {
		out[i] = sstable.Record{Seq: r.Seq, Key: r.Key, Value: r.Value, Deleted: r.Deleted}
	}
	return out
}
