test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

rebuild-verify:
	bash scripts/verify_rebuild.sh
