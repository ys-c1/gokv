.PHONY: test bench verify race fmt vet

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

race:
	go test -race ./...

fmt:
	gofmt -w cmd internal

vet:
	go vet ./...

# 本题（reczz28juCBMr7hy：8 层读放大 + 选择器振荡）一键验收：
# 全量单测 → 新包竞态 → 振荡复现 → quick/ten/large 三场景 SLO 硬门 → 汇总。
# 可用环境变量调整：SLO_SKIP_RACE=1、SLO_SOAK_SECONDS=60、MIN_MEM_AVAILABLE_MB=0
verify:
	bash scripts/verify_slo.sh
