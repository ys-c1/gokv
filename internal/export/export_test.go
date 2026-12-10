package export

import (
	"testing"

	"gokv/internal/model"
)

func TestBuildDedup(t *testing.T) {
	a := []Pair{{Key: "b", Val: []byte("1")}, {Key: "a", Val: []byte("1")}}
	b := []Pair{{Key: "b", Val: []byte("2")}}
	pl, err := Build([][]Pair{a, b}, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(pl.Pairs) != 2 || pl.Pairs[0].Key != "a" || string(pl.Pairs[1].Val) != "2" {
		t.Fatalf("导出结果不对：%+v", pl.Pairs)
	}
	if pl.LSN != 7 || pl.Checksum() != 4 {
		t.Fatalf("位点或校验不对：%d %d", pl.LSN, pl.Checksum())
	}
	if _, err := Build(nil, -1); err != model.ErrBadOption {
		t.Fatal("负位点应报错")
	}
}
