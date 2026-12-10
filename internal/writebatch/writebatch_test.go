package writebatch

import (
	"testing"

	"gokv/internal/model"
)

func TestCommitAtomic(t *testing.T) {
	dst := map[string][]byte{"a": []byte("1")}
	b := &Batch{}
	_ = b.Put("b", []byte("2"))
	_ = b.Delete("a")
	n, err := b.Commit(dst)
	if err != nil || n != 2 {
		t.Fatalf("提交失败：%d %v", n, err)
	}
	if _, ok := dst["a"]; ok || string(dst["b"]) != "2" {
		t.Fatalf("结果不对：%v", dst)
	}
	if _, err := (&Batch{}).Commit(dst); err != model.ErrBadOption {
		t.Fatal("空批应报错")
	}
}
