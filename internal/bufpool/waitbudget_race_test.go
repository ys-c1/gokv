//go:build race

package bufpool

// -race 构建下不检查挂钟 p99：检测器插桩会放大临界区开销，
// 排队延迟不再反映生产行为；其余 SLO（0 失败、复用率、内存）照常验收。
// 这里给一个宽松上限，仅防“池把等待者永远挂着”这种功能回归。
const waitBudgetUs = 60_000
