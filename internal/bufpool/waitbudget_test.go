//go:build !race

package bufpool

// 非 race 构建下的延迟预算。读路径 p99 上限 9ms 是题面 SLO；
// 这个预算只在没有数据竞争检测插桩时成立——-race 会把每次访问放慢
// 5~20 倍，测得的“等待延迟”包含检测器开销而非池本身的排队时间。
const waitBudgetUs = maxWaitUs
