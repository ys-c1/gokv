package manifestcheck

import "testing"

// TestAcceptanceSLA 跑完整工单场景并要求题面每一条硬门槛通过。
// 这也是 `go test ./...` 的一部分；scripts/verify_manifest.sh 还会用
// -race 重复本包与 internal/manifest，并通过 cmd/manifestcheck 产出报告。
func TestAcceptanceSLA(t *testing.T) {
	rep, err := Run(DefaultConfig())
	if err != nil {
		t.Fatalf("验收场景执行失败: %v", err)
	}
	t.Logf("\n%s", Summary(rep))
	for _, g := range rep.Gates {
		if !g.Pass {
			t.Errorf("门槛未通过: %s\n  实测: %s\n  要求: %s", g.Name, g.Actual, g.Threshold)
		}
	}
	if !rep.Pass {
		t.Fatalf("manifest 验收存在未通过门槛，详见报告")
	}
}

// TestSmallRoundConfig 验证自定义轮数配置同样确定性收敛。
func TestSmallRoundConfig(t *testing.T) {
	rep, err := Run(Config{Rounds: 3, LegacyRounds: 2, ReadTotal: 280})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Rounds) != 3 || len(rep.Legacy.RoundHashes) != 2 {
		t.Fatalf("轮数配置未生效: rounds=%d legacy=%d", len(rep.Rounds), len(rep.Legacy.RoundHashes))
	}
	if !rep.Pass {
		for _, g := range rep.Gates {
			if !g.Pass {
				t.Errorf("门槛 %s 失败: %s", g.Name, g.Actual)
			}
		}
		t.Fatal("小规模配置也应全部通过")
	}
}
