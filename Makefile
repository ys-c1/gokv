test:
	go test ./...

race:
	go test -race -count=1 ./...

bench:
	go test -bench=. -benchmem ./...

# 本题（压缩写路径：25μs / 512MB / 60% / 1.8x / 2x / 一致 / 并发计数 / 边界长稳）
# 一键验收：gofmt/vet/全量测试/compress 竞态/基准/bad 复现/accept SLA/long 长稳/gate
verify-compress:
	bash scripts/verify_compress.sh

.PHONY: test race bench verify-compress
