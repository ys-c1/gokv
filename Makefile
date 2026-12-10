.PHONY: test bench verify-io vet fmt

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

# 统计口径验收：并发不丢不重、对账偏差、开销、内存、长跑漂移
verify-io:
	bash scripts/verify_io.sh
