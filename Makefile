.PHONY: test bench vet fmt blockcheck-verify blockcheck-verify-full

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

# 块校验验收（写吞吐/坏块定位/常驻内存/错误语义/并发一致/边界块）
blockcheck-verify:
	bash scripts/verify_blockcheck.sh quick

blockcheck-verify-full:
	bash scripts/verify_blockcheck.sh full
