.PHONY: test bench bloom-verify bloom-verify-full

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

bloom-verify:
	bash scripts/verify_bloom.sh quick

bloom-verify-full:
	bash scripts/verify_bloom.sh full
