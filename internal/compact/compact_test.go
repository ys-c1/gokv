package compact

import (
	"testing"

	"gokv/internal/model"
)

func TestMergeTombstone(t *testing.T) {
	a := []model.Entry{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("1")}}
	b := []model.Entry{{Key: "a", Value: []byte("2")}, {Key: "c", Deleted: true}}
	got := Merge([][]model.Entry{a, b})
	if len(got) != 2 || got[0].Key != "a" || string(got[0].Value) != "2" {
		t.Fatalf("归并结果不对：%v", got)
	}
}

func TestPickAndAmplification(t *testing.T) {
	levels := []Level{{Files: 5, Bytes: 100}, {Files: 1, Bytes: 50}}
	if from, to, ok := Pick(levels, 3); !ok || from != 0 || to != 1 {
		t.Fatalf("选层不对：%d %d %v", from, to, ok)
	}
	if amp := Amplification(levels, 50); amp != 3 {
		t.Fatalf("写放大应为 3，实为 %v", amp)
	}
}
