package engine

import (
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
)

// WAL 载荷就是一条 Record 的编码；外层再加 internal/wal 的长度+CRC 帧。
// 这里的扫描器与 internal/wal 的帧格式一致（u32 长度 | u32 CRC | 载荷），
// 但对尾部撕裂帧宽容：重放完好帧后停止（撕裂字节随旧 WAL 在检查点后删除）。

func encodeWALRecord(key string, val []byte, seq uint64, del bool) []byte {
	return encodeRecord(nil, Record{Seq: seq, Key: key, Value: val, Deleted: del})
}

func decodeWALRecord(b []byte) (key string, val []byte, seq uint64, del bool, err error) {
	r, _, err := decodeRecordAt(b, 0)
	if err != nil {
		return "", nil, 0, false, err
	}
	return r.Key, r.Value, r.Seq, r.Deleted, nil
}

func walPathByGen(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%06d.log", gen))
}

// findWALs 返回目录下全部 WAL 世代文件，按世代升序。
func findWALs(dir string) []string {
	matches, err := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if err != nil {
		return nil
	}
	sort.Strings(matches)
	return matches
}

// replayWALs 重放所有 WAL，按 key 合并保留最大序号记录；返回合并表与最大序号。
func replayWALs(paths []string) (map[string]memEntry, uint64, error) {
	merged := make(map[string]memEntry)
	var maxSeq uint64
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, 0, err
		}
		off := 0
		for off+frameHeaderSize <= len(raw) {
			plen := int(uint32(raw[off]) | uint32(raw[off+1])<<8 |
				uint32(raw[off+2])<<16 | uint32(raw[off+3])<<24)
			sum := uint32(raw[off+4]) | uint32(raw[off+5])<<8 |
				uint32(raw[off+6])<<16 | uint32(raw[off+7])<<24
			if plen <= 0 || off+frameHeaderSize+plen > len(raw) {
				break // 撕裂尾部
			}
			payload := raw[off+frameHeaderSize : off+frameHeaderSize+plen]
			if crc32.ChecksumIEEE(payload) != sum {
				break
			}
			r, _, derr := decodeRecordAt(payload, 0)
			if derr != nil {
				break
			}
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
			cur, ok := merged[r.Key]
			if !ok || r.Seq >= cur.seq {
				merged[r.Key] = memEntry{val: r.Value, seq: r.Seq, deleted: r.Deleted}
			}
			off += frameHeaderSize + plen
		}
	}
	return merged, maxSeq, nil
}
