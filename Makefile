.PHONY: test bench manifest-verify manifest-accept

test:
	go test ./...

bench:
	go test -bench=. -benchmem ./...

# manifest 重启一致性工单一键验收（gofmt/vet/全量测试/race/端到端门槛+报告）
manifest-verify:
	bash scripts/verify_manifest.sh

# 只跑端到端场景驱动并生成 reports/ 下的 JSON/Markdown 报告
manifest-accept:
	go run ./cmd/manifestcheck --rounds 10 \
		--report reports/manifest-acceptance.json \
		--md reports/manifest-report.md
