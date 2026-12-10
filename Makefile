.PHONY: test bench vet fmt verify race-index

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

race-index:
	go test -race -count=1 ./internal/index

# 索引 SLO 一键验收：gofmt + vet + 全量测试 + index 竞态 + cmd/indexverify 十二项指标
verify:
	bash scripts/verify.sh
