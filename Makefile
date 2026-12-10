.PHONY: test bench vet verify verify-quick verify-full

test:
	go test ./...

vet:
	go vet ./...

bench:
	go test -bench=. -benchmem ./...

# 任务 28795 一键验收：重启前后磁盘读对照 / p99 / RSS / 并发一致性
verify-quick:
	bash scripts/verify_p95.sh quick

verify-full:
	bash scripts/verify_p95.sh full

verify: verify-quick
