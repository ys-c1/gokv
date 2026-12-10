// Package manifestcheck 是“重启后文件列表与磁盘不一致”工单的端到端
// 验收场景：在临时目录里构造与工单同构的现场（6 个已删除文件仍在清单、
// 2 个在用文件漏登、编辑日志尾部半条记录、1.2% 读失败），分别用
// 旧恢复路径（legacy.go，只读对照）与 internal/manifest 的新恢复路径
// 跑多轮重启，量化核对题面全部硬指标，并输出 JSON / Markdown 报告。
//
// 它同时被 internal/manifestcheck 的 Go 测试与 cmd/manifestcheck 驱动使用，
// 因此 `go test ./...` 与 `bash scripts/verify_manifest.sh` 跑的是同一份场景。
package manifestcheck

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"

	"gokv/internal/manifest"
)

// encodeManifestFrame 构造一条 add 编辑帧，场景种子与生产恢复共用同一套编解码。
func encodeManifestFrame(seq int64, name string, size int64) ([]byte, error) {
	return manifest.EncodeFrame(manifest.Record{
		Seq:   seq,
		Op:    manifest.OpAdd,
		Name:  name,
		Bytes: size,
	})
}

const (
	// KeepCount 是磁盘与清单前缀里都稳定存在的文件数。
	KeepCount = 26
	// GhostCount 是“磁盘已删除但重启后清单仍多出”的文件数（题面 6）。
	GhostCount = 6
	// LiveCount 是“磁盘在用但清单漏掉”的文件数（题面 2）。
	LiveCount = 2

	// ReadTotal 是对照读负载总请求数：10000。
	ReadTotal = 10000
	// GhostReadsEach 是每个幽灵文件被读取的次数：6*20=120 次失败，
	// 120/10000 = 1.2%，精确复现工单读失败率。
	GhostReadsEach = 20
	// KeepReadsEach 是每个稳定文件被成功校验读取的次数：26*380=9880。
	KeepReadsEach = 380

	// DefaultRounds 是修复后重复重启轮数（题面：重启多次不漂移）。
	DefaultRounds = 10
	// LegacyRounds 是旧路径重复解析轮数，用于证明偏差可复现。
	LegacyRounds = 5
)

// Incident 是构造好的事故现场及其真值。
type Incident struct {
	Root   string
	Keeps  []string // keep-00..keep-25，磁盘与日志前缀都有
	Ghosts []string // del-00..05，日志前缀有 add、磁盘已删除
	Lives  []string // live-00..01，磁盘有、日志前缀没有

	// DiskTruth 是磁盘 files/ 目录的真实内容（28 个文件）。
	DiskTruth map[string][]byte
	// KeepSizes 记录稳定文件在日志前缀里登记的字节数。
	KeepSizes map[string]int64
	// GhostSizes 记录幽灵文件在日志前缀里登记的字节数。
	GhostSizes map[string]int64

	// PrefixRecords 是半记录之前的有效日志条数（32 = 26+6）。
	PrefixRecords int
	// HalfTailBytes 是尾部半条帧实际写入的字节数。
	HalfTailBytes int
}

// CanonicalNames 返回磁盘真值文件的排序名字（28 个）。
func (in *Incident) CanonicalNames() []string {
	names := make([]string, 0, len(in.DiskTruth))
	for n := range in.DiskTruth {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// DeterministicContent 生成带标记的确定性文件内容，保证多次构造可复现。
func DeterministicContent(seed string, size int) []byte {
	b := make([]byte, size)
	h := fnv.New64a()
	_, _ = h.Write([]byte(seed))
	base := h.Sum64()
	for i := range b {
		b[i] = byte((base >> uint((i%8)*8)) ^ uint64(i*31+len(seed)))
	}
	marker := []byte("MFCHECK:" + seed + ":")
	copy(b, marker)
	return b
}

// BuildIncident 在 root 下构造事故现场。root 会被创建；调用方负责清理。
func BuildIncident(root string) (*Incident, error) {
	filesDir := filepath.Join(root, "files")
	if err := os.MkdirAll(filesDir, 0o755); err != nil {
		return nil, err
	}
	in := &Incident{
		Root:       root,
		DiskTruth:  map[string][]byte{},
		KeepSizes:  map[string]int64{},
		GhostSizes: map[string]int64{},
	}

	var journal bytes.Buffer
	seq := int64(0)
	appendAdd := func(name string, size int64) error {
		seq++
		frame, err := encodeManifestFrame(seq, name, size)
		if err != nil {
			return err
		}
		journal.Write(frame)
		return nil
	}
	writeDisk := func(name string, data []byte) error {
		return os.WriteFile(filepath.Join(filesDir, name), data, 0o644)
	}

	// 26 个稳定文件：数据在磁盘、add 记录在日志一致前缀。
	for i := 0; i < KeepCount; i++ {
		name := fmt.Sprintf("keep-%02d", i)
		size := 256 + i*128 + (i%7)*37
		data := DeterministicContent(name, size)
		if err := writeDisk(name, data); err != nil {
			return nil, err
		}
		in.DiskTruth[name] = data
		in.KeepSizes[name] = int64(size)
		in.Keeps = append(in.Keeps, name)
		if err := appendAdd(name, int64(size)); err != nil {
			return nil, err
		}
	}

	// 6 个已删除文件：删除的数据操作已落盘（先写后删），
	// 但对应的删除编辑随崩溃时的尾批一起变成半记录而丢失；
	// 日志一致前缀里只留下它们的 add。
	for i := 0; i < GhostCount; i++ {
		name := fmt.Sprintf("del-%02d", i)
		size := 512 + i*256
		data := DeterministicContent(name, size)
		if err := writeDisk(name, data); err != nil {
			return nil, err
		}
		if err := os.Remove(filepath.Join(filesDir, name)); err != nil {
			return nil, err
		}
		in.Ghosts = append(in.Ghosts, name)
		in.GhostSizes[name] = int64(size)
		if err := appendAdd(name, int64(size)); err != nil {
			return nil, err
		}
	}
	in.PrefixRecords = int(seq) // 32

	// 2 个在用新文件：数据已落盘，但 add 属于未完整写入的尾批，
	// 日志前缀里没有它们。
	for i := 0; i < LiveCount; i++ {
		name := fmt.Sprintf("live-%02d", i)
		size := 4096 + i*2048
		data := DeterministicContent(name, size)
		if err := writeDisk(name, data); err != nil {
			return nil, err
		}
		in.DiskTruth[name] = data
		in.Lives = append(in.Lives, name)
	}

	// 尾部半条记录：一条完整帧只写前一半字节（帧头完整、载荷截断）。
	half, err := encodeManifestFrame(seq+1, "live-02", 8192)
	if err != nil {
		return nil, err
	}
	in.HalfTailBytes = len(half) / 2
	journal.Write(half[:in.HalfTailBytes])

	if err := os.WriteFile(filepath.Join(root, "manifest.log"), journal.Bytes(), 0o644); err != nil {
		return nil, err
	}
	return in, nil
}

// ReadOp 是一次读请求。Verify=true 时把读到的内容与 DiskTruth 比对。
type ReadOp struct {
	Name   string
	Verify bool
}

// ReadOutcome 是读负载的结算。
type ReadOutcome struct {
	Total       int
	Failed      int
	Mismatch    int
	FailedNames []string
}

// executeReads 直接对 filesDir 执行读计划，统计失败与内容不一致。
func executeReads(filesDir string, plan []ReadOp, truth map[string][]byte) ReadOutcome {
	out := ReadOutcome{Total: len(plan)}
	for _, op := range plan {
		data, err := os.ReadFile(filepath.Join(filesDir, op.Name))
		if err != nil {
			out.Failed++
			if len(out.FailedNames) < 12 {
				out.FailedNames = append(out.FailedNames, op.Name)
			}
			continue
		}
		if op.Verify {
			want, ok := truth[op.Name]
			if !ok || !bytes.Equal(data, want) {
				out.Mismatch++
			}
		}
	}
	return out
}
