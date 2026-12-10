package tier

import (
	"testing"

	"gokv/internal/model"
)

func TestPickAndAmp(t *testing.T) {
	ls := []Level{{Files: 4, Bytes: 100}, {Files: 9, Bytes: 200}, {Files: 6, Bytes: 300}}
	i, ok := Pick(ls, 5)
	if !ok || i != 1 {
		t.Fatalf("应选第 2 层：%d %v", i, ok)
	}
	amp, err := Amplification(ls, 200)
	if err != nil || amp != 3 {
		t.Fatalf("写放大应为 3：%v %v", amp, err)
	}
	if _, err := Amplification(ls, 0); err != model.ErrBadOption {
		t.Fatal("零用户字节应报错")
	}
	if Depth(ls) != 3 {
		t.Fatal("层数不对")
	}
}
