package prefetch

import (
	"testing"

	"gokv/internal/model"
)

func TestPlanAndHitRate(t *testing.T) {
	reqs := []Req{{Key: "a", Next: []string{"b", "c"}}, {Key: "b", Next: []string{"c", "d"}}}
	got := Plan(reqs, 2)
	if len(got) != 2 || got[0] != "c" || got[1] != "d" {
		t.Fatalf("预取计划不对：%v", got)
	}
	r, err := HitRate(got, map[string]bool{"c": true})
	if err != nil || r != 0.5 {
		t.Fatalf("命中率应为 0.5：%v %v", r, err)
	}
	if _, err := HitRate(got, nil); err != model.ErrBadOption {
		t.Fatal("缺访问集合应报错")
	}
	if r, _ := HitRate(nil, map[string]bool{}); r != 0 {
		t.Fatalf("空预取应为 0：%v", r)
	}
}
