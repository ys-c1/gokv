test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

# 一致性导出验收（400k 键）：fixed 必须 PASS，buggy 必须复现事故（退出码 1）
verify-export:
	go build -o /tmp/gokv-exportcheck ./cmd/exportcheck
	/tmp/gokv-exportcheck -keys 400000 -val-bytes 128 -rounds 3 -writers 4 -mem-mb 16 -no-history \
		-report artifacts/ec-fixed.json -dir /tmp/gokv-ec
	! /tmp/gokv-exportcheck -keys 400000 -val-bytes 128 -rounds 2 -writers 4 -mem-mb 16 -mode buggy \
		-report artifacts/ec-buggy.json -dir /tmp/gokv-ecb

.PHONY: test bench vet verify-export
