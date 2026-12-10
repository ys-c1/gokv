test:
	go test ./...

race:
	go test -race -count=1 ./...

bench:
	go test -bench=. -benchmem ./...

# 本题（200 万键反复覆盖）一键验收：gofmt/vet/测试/竞态/200 万键 SLA 与长稳
verify-overwrite:
	bash scripts/verify_overwrite.sh

.PHONY: test race bench verify-overwrite
