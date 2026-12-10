//go:build race

package snapshot

// raceInstrumented 在 `go test -race` 构建下为 true：race 插桩会放大
// 计时并可能在整机过载时产生调度离群，此时延迟测试只校验 p99 SLA。
const raceInstrumented = true
