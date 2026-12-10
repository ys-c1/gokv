//go:build !race

package rebuild

// RaceEnabled 在普通构建（含平台验收脚本的 go test / go run）中为 false。
const RaceEnabled = false
