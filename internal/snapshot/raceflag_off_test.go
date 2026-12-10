//go:build !race

package snapshot

// raceInstrumented 在普通测试构建下为 false：此时计时断言按生产口径
// 执行严格的单次最大耗时门限。
const raceInstrumented = false
