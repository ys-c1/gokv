.PHONY: test bench verify-prefetch

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

# 预取自适应修复的一键验收：race 测试 + 全仓库测试 + SLO 门禁验证器。
verify-prefetch:
	bash scripts/verify.sh
