package rebuild

// 本文件保留事故中的旧实现形态，仅用于回归对照与 benchmark，
// 生产路径（Group.Rebuild / StreamRebuild / Manager）绝不调用它们。

// SlowRebuild 是旧版逐字节重建的“正确但慢”参照：结果与快速字路径
// 完全一致，但没有 8 字节字并行，可用于测试中逐字节交叉验证与性能对照。
func SlowRebuild(g *Group, miss int) ([]byte, error) {
	if err := g.Validate(); err != nil {
		return nil, err
	}
	if miss < 0 || miss >= len(g.Data) {
		return nil, ErrBadIndex
	}
	if err := g.checkSurvivors(miss); err != nil {
		return nil, err
	}
	out := make([]byte, g.Size)
	for j := 0; j < g.Size; j++ {
		out[j] = g.Parity[j]
		for i, d := range g.Data {
			if i == miss {
				continue
			}
			out[j] ^= d[j]
		}
	}
	return out, nil
}

// BuggyAliasRebuildAll 复现事故里“重建出的 4 块有 3 块与原始不一致”
// 的典型根因：四个结果槽复用同一个底层 buf（循环外分配一次并直接把
// buf 存入结果），循环结束后 4 个结果全部指向最后一次重建的内容；
// 同时异或循环按 min 长度截断，块长度到达边界时尾部被静默丢弃。
//
// 在 N=4 的健康条带上，返回的 4 个切片共享同一数组且等于第 4 块的
// 正确重建，因此与原始数据比较恰有 3 块不一致——与事故现象一致。
// 新实现的 Restore 每次返回独立切片并逐块校验，不存在该别名问题。
func BuggyAliasRebuildAll(g *Group) [][]byte {
	n := len(g.Data)
	out := make([][]byte, n)
	buf := make([]byte, g.Size) // 事故根因：四个结果共享这一个缓冲
	for miss := 0; miss < n; miss++ {
		copy(buf, g.Parity)
		for i, d := range g.Data {
			if i == miss {
				continue
			}
			lim := len(buf)
			if len(d) < lim {
				lim = len(d) // 边界截断：短块尾部不参与，结果静默错误
			}
			for j := 0; j < lim; j++ {
				buf[j] ^= d[j]
			}
		}
		out[miss] = buf // BUG：存入的是共享数组而非独立副本
	}
	return out
}
