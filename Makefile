.PHONY: test bench verify vet fmt

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

# 一键验收：单元测试（含 SIGKILL 崩溃恢复）+ 五项 SLO 指标 + JSON 报告
verify:
	bash scripts/verify.sh
