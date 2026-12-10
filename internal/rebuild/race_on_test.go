//go:build race

package rebuild

// RaceEnabled 在 `go test -race` 构建中为 true。
// 竞态插桩会显著抬高测试进程的 RSS 高水位（与产品内存上限无关），
// 因此 128MB 进程 RSS 硬门禁只在非 race 构建中强制执行。
const RaceEnabled = true
