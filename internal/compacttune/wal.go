package compacttune

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// WAL 段文件：帧 = [payloadLen u32][crc32(payload) u32][payload]。
// 每次 Put 在 Engine.writeMu 内完成 append+sync，返回成功即已落盘。
// 合并/flush 与写入并发，但 WAL 段按 memtable 代际轮转，旧段在对应
// 表发布到 manifest 后才删除；崩溃恢复重放所有残留段并做一次检查点 flush。

const walPrefix = "wal-"
const walSuffix = ".log"

type walSegment struct {
	mu      sync.Mutex
	f       *os.File
	path    string
	n       int64
	counter *atomic.Int64
}

func walPath(dir string, gen uint64) string {
	return filepath.Join(dir, "wal", walPrefix+itoa(gen)+walSuffix)
}

// itoa 避免引入 strconv 的额外引用（语义同 strconv.FormatUint）。
func itoa(x uint64) string {
	if x == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for x > 0 {
		i--
		buf[i] = byte('0' + x%10)
		x /= 10
	}
	return string(buf[i:])
}

func createWALSegment(path string, counter *atomic.Int64) (*walSegment, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &walSegment{f: f, path: path, counter: counter}, nil
}

func openWALSegment(path string, counter *atomic.Int64) (*walSegment, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &walSegment{f: f, path: path, n: st.Size(), counter: counter}, nil
}

// append 写入一帧并计入磁盘写字节。
func (w *walSegment) append(payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	frame := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32Bytes(payload))
	copy(frame[8:], payload)
	n, err := w.f.Write(frame)
	if n > 0 && w.counter != nil {
		w.counter.Add(int64(n))
	}
	if err != nil {
		return err
	}
	w.n += int64(n)
	return nil
}

func (w *walSegment) sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Sync()
}

func (w *walSegment) size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

func (w *walSegment) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

func (w *walSegment) remove() error {
	_ = w.f.Close()
	return os.Remove(w.path)
}

// listWALSegments 按代际号升序列出 wal/ 下的段文件。
func listWALSegments(dir string) ([]string, error) {
	wd := filepath.Join(dir, "wal")
	entries, err := os.ReadDir(wd)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}	var out []string
	for _, e := range entries {
		n := e.Name()
		if strings.HasPrefix(n, walPrefix) && strings.HasSuffix(n, walSuffix) {
			out = append(out, filepath.Join(wd, n))
		}
	}
	sort.Slice(out, func(i, j int) bool { return walGen(out[i]) < walGen(out[j]) })
	return out, nil
}

func walGen(path string) uint64 {
	n := filepath.Base(path)
	n = strings.TrimPrefix(n, walPrefix)
	n = strings.TrimSuffix(n, walSuffix)
	var x uint64
	for _, c := range n {
		if c < '0' || c > '9' {
			return 0
		}
		x = x*10 + uint64(c-'0')
	}
	return x
}

// scanWAL 顺序扫描帧；遇到尾部残缺/校验失败时停在最后一个完整帧边界，
// 返回该偏移与已校验通过的记录载荷。
func scanWAL(path string) (goodOffset int64, payloads [][]byte, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, nil, err
	}
	off := 0
	for off+8 <= len(raw) {
		n := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		sum := binary.LittleEndian.Uint32(raw[off+4 : off+8])
		if n <= 0 || off+8+n > len(raw) {
			break // 尾部半帧
		}
		body := raw[off+8 : off+8+n]
		if crc32Bytes(body) != sum {
			break // 尾部损坏
		}
		payloads = append(payloads, append([]byte(nil), body...))
		off += 8 + n
		goodOffset = int64(off)
	}
	return goodOffset, payloads, nil
}

// repairWAL 扫描并把残缺尾部截断到最后完整边界，返回可继续追加的段。
func repairWAL(path string, counter *atomic.Int64) (*walSegment, int, error) {
	good, payloads, err := scanWAL(path)
	if err != nil {
		return nil, 0, err
	}
	if st, statErr := os.Stat(path); statErr == nil && st.Size() > good {
		f, oerr := os.OpenFile(path, os.O_RDWR, 0o644)
		if oerr != nil {
			return nil, 0, oerr
		}
		if terr := f.Truncate(good); terr != nil {
			_ = f.Close()
			return nil, 0, terr
		}
		if serr := f.Sync(); serr != nil {
			_ = f.Close()
			return nil, 0, serr
		}
		_ = f.Close()
	}
	seg, err := openWALSegment(path, counter)
	if err != nil {
		return nil, 0, err
	}
	return seg, len(payloads), nil
}
