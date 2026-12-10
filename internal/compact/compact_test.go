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

func TestMergeEntriesTombstoneWins(t *testing.T) {
	// 旧→新三路，同 key 在多路出现，最新一路的墓碑必须胜出并保留。
	oldest := []model.Entry{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("1")}}
	middle := []model.Entry{{Key: "a", Value: []byte("2")}}
	newest := []model.Entry{{Key: "a", Deleted: true}, {Key: "c", Value: []byte("9")}}
	got := MergeEntries([][]model.Entry{oldest, middle, newest})
	want := map[string]model.Entry{
		"a": {Key: "a", Deleted: true},
		"b": {Key: "b", Value: []byte("1")},
		"c": {Key: "c", Value: []byte("9")},
	}
	if len(got) != len(want) {
		t.Fatalf("条数不对：%v", got)
	}
	for _, e := range got {
		w, ok := want[e.Key]
		if !ok || e.Deleted != w.Deleted || string(e.Value) != string(w.Value) {
			t.Fatalf("%s 归并不对：%+v want %+v", e.Key, e, w)
		}
	}
	if len(DropTombstones(got)) != 2 {
		t.Fatal("底层压缩应丢弃墓碑")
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
