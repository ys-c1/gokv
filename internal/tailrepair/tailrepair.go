// Package tailrepair 处理掉电后多个数据文件尾部截断的修复。
//
// 设计要点：
//   - 记录帧自描述：魔数 + 长度 + CRC32 + 载荷，帧边界可在一次顺序扫描中确定，
//     修复整体是 O(总字节) 的单遍扫描，不做全文件重读或重试，保证耗时有界。
//   - 每个文件独立扫描：尾部不完整或校验失败的帧判定为不可恢复，
//     截到最后一条完整好帧之后；好文件原样保留。
//   - 不可恢复的记录进丢失清单（按文件 + 序号 + 偏移标记），读取侧据此返回明确标记，
//     绝不把半截字节当成正常数据返回。
//   - 同一截断输入多次修复结果完全一致（纯函数、确定性边界），
//     在尾部边界附近反复截断时安全长度单调不增、结果稳定。
package tailrepair

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// 帧布局：[magic 1B][length 4B 大端][crc32 4B][payload length B]
const (
	magicByte byte = 0xAB
	headerLen      = 1 + 4 + 4
)

// 状态标记：读取侧据此区分正常数据与明确的丢失标记，永远拿不到错误值。
const (
	StatusOK        = 0 // 完整且校验通过
	StatusTruncated = 1 // 帧不完整（尾部被截）
	StatusChecksum  = 2 // 帧完整但校验失败
)

// ErrEmpty 表示输入文件为空，调用方可视为无需修复。
var ErrEmpty = errors.New("文件为空，无可修复记录")

// LostRecord 标记一条不可恢复的记录，只给定位信息不猜内容。
type LostRecord struct {
	File   string
	Index  int // 该文件内的帧序号（从 0 开始，含丢失帧自身）
	Offset int // 帧起始偏移
	Status int // StatusTruncated / StatusChecksum
	Have   int // 实际读到的字节数
	Want   int // 帧声明的完整字节数（截断时可能仅读到部分头部）
}

// FileReport 是单个文件的修复结论。
type FileReport struct {
	File       string
	Good       int  // 可正常读出的记录数
	Lost       int  // 不可恢复、已明确标记的记录数
	SafeLen    int  // 修复后文件应保留的字节长度
	WasHealthy bool // 扫描时无任何损坏
}

// FileInput 指定一个待修复文件及其写入侧声明的记录数。
//
// Expected 来自清单/日志中已确认提交的帧序号上界（-1 表示未知，
// 此时只能标记实际扫到的残帧）。掉电截断会让 Expected 与实际好帧数
// 之间出现差额，差额中的每条记录都显式标记为丢失，而不是静默消失。
type FileInput struct {
	Name     string
	Raw      []byte
	Expected int
}

// Record 是修复后读出的一条记录。
// OK 为 false 时 Payload 必为 nil，调用方必须按 Lost 处理而不能使用 Payload。
type Record struct {
	Index   int
	OK      bool
	Status  int
	Payload []byte
}

// ScanFile 单遍扫描一个文件，返回好帧、丢失标记与安全长度，不修改输入。
//
// 扫描在遇到第一个坏帧后即确定安全边界：掉电截断只会发生在文件尾部，
// 坏帧之后的字节不属于任何完整帧，统一归入尾部丢弃范围。
func ScanFile(file string, raw []byte) (recs []Record, lost []LostRecord, report FileReport) {
	report = FileReport{File: file, WasHealthy: true}
	if len(raw) == 0 {
		return recs, lost, report
	}
	off := 0
	idx := 0
	for off < len(raw) {
		// 头部都不完整：尾部截断，剩余字节全部不可恢复。
		if off+headerLen > len(raw) {
			report.WasHealthy = false
			lost = append(lost, LostRecord{
				File: file, Index: idx, Offset: off,
				Status: StatusTruncated, Have: len(raw) - off, Want: -1,
			})
			break
		}
		if raw[off] != magicByte {
			// 魔数错位说明帧边界已破坏，尾部整体不可信。
			report.WasHealthy = false
			lost = append(lost, LostRecord{
				File: file, Index: idx, Offset: off,
				Status: StatusChecksum, Have: len(raw) - off, Want: -1,
			})
			break
		}
		n := int(binary.BigEndian.Uint32(raw[off+1 : off+5]))
		frameLen := headerLen + n
		if n < 0 || off+frameLen > len(raw) {
			report.WasHealthy = false
			lost = append(lost, LostRecord{
				File: file, Index: idx, Offset: off,
				Status: StatusTruncated, Have: len(raw) - off, Want: frameLen,
			})
			break
		}
		body := raw[off+headerLen : off+frameLen]
		sum := binary.BigEndian.Uint32(raw[off+5 : off+9])
		if crc32.ChecksumIEEE(body) != sum {
			report.WasHealthy = false
			lost = append(lost, LostRecord{
				File: file, Index: idx, Offset: off,
				Status: StatusChecksum, Have: frameLen, Want: frameLen,
			})
			break
		}
		recs = append(recs, Record{
			Index: idx, OK: true, Status: StatusOK,
			Payload: append([]byte(nil), body...),
		})
		report.Good++
		off += frameLen
		idx++
	}
	report.SafeLen = off
	report.Lost = len(lost)
	return recs, lost, report
}

// BuildFrame 按帧格式编码一条记录，供写入侧与测试构造文件使用。
func BuildFrame(payload []byte) []byte {
	out := make([]byte, headerLen+len(payload))
	out[0] = magicByte
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	binary.BigEndian.PutUint32(out[5:9], crc32.ChecksumIEEE(payload))
	copy(out[headerLen:], payload)
	return out
}

// TruncateAt 返回 raw 截断到安全长度的副本，长度非法时返回错误。
func TruncateAt(raw []byte, safeLen int) ([]byte, error) {
	if safeLen < 0 || safeLen > len(raw) {
		return nil, errors.New("安全长度越界")
	}
	return append([]byte(nil), raw[:safeLen]...), nil
}

// Summary 汇总多个文件的修复结论。
type Summary struct {
	Files        int
	Good         int
	Lost         int
	Healthy      int
	Reports      []FileReport
	AllLost      []LostRecord
	BytesScanned int
}

// Repair 对多个文件执行一次确定性修复。
//
// 每个文件给出写入侧声明的记录数 Expected：扫描得到的好帧之外、声明范围
// 之内的记录全部进丢失清单（StatusTruncated），读取侧据此返回明确标记而非
// 错误值。整个过程单遍扫描、无重试无随机化，同一输入任意次调用结果一致，
// 耗时随总字节线性增长。
func Repair(inputs []FileInput) (fixed map[string][]byte, recs map[string][]Record, summary Summary, err error) {
	fixed = make(map[string][]byte, len(inputs))
	recs = make(map[string][]Record, len(inputs))
	summary.Reports = make([]FileReport, 0, len(inputs))
	for _, in := range inputs {
		if in.Expected < -1 {
			return nil, nil, summary, errors.New("期望记录数非法：" + in.Name)
		}
		summary.BytesScanned += len(in.Raw)
		rs, lost, rep := ScanFile(in.Name, in.Raw)

		// 用写入侧声明补齐“整条消失”的记录标记：残帧本身已在 lost 中占一个序号，
		// 其后彻底没有字节的记录按序号区间逐条标记。
		if in.Expected >= 0 {
			missing := in.Expected - rep.Good
			if missing < 0 {
				return nil, nil, summary, errors.New("好帧数超过写入声明：" + in.Name)
			}
			nextIdx := rep.Good + len(lost)
			for ; nextIdx < in.Expected; nextIdx++ {
				lost = append(lost, LostRecord{
					File: in.Name, Index: nextIdx, Offset: -1,
					Status: StatusTruncated, Have: 0, Want: -1,
				})
			}
			rep.Lost = len(lost)
			if rep.Lost > 0 {
				rep.WasHealthy = false
			}
		}

		trimmed, terr := TruncateAt(in.Raw, rep.SafeLen)
		if terr != nil {
			return nil, nil, summary, terr
		}
		fixed[in.Name] = trimmed
		recs[in.Name] = rs
		summary.AllLost = append(summary.AllLost, lost...)
		summary.Reports = append(summary.Reports, rep)
		summary.Good += rep.Good
		summary.Lost += rep.Lost
		if rep.WasHealthy {
			summary.Healthy++
		}
	}
	summary.Files = len(inputs)
	return fixed, recs, summary, nil
}

// RepeatedTruncate 模拟在文件尾部边界反复截断的场景。
//
// 依次应用 cuts 给出的目标长度（每次基于上一次的结果再截），
// 返回每次截断后扫描出的安全长度。安全长度始终等于当前文件长度内
// 最后一条完整好帧的边界，因此单调不增，且对同一切割序列完全可复现。
func RepeatedTruncate(raw []byte, cuts []int) (safeLens []int, finalRaw []byte) {
	cur := append([]byte(nil), raw...)
	safeLens = make([]int, 0, len(cuts))
	for _, cut := range cuts {
		if cut < 0 {
			cut = 0
		}
		if cut > len(cur) {
			cut = len(cur)
		}
		cur = cur[:cut]
		_, _, rep := ScanFile("", cur)
		safeLens = append(safeLens, rep.SafeLen)
	}
	return safeLens, cur
}
