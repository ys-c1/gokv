package manifest

import (
	"testing"

	"gokv/internal/model"
)

func TestApplyAndFiles(t *testing.T) {
	v := New()
	if err := v.Apply(FileMeta{Level: 0, Name: "a.sst", Bytes: 10}, true); err != nil {
		t.Fatal(err)
	}
	if err := v.Apply(FileMeta{Level: 0, Name: "a.sst"}, true); err != model.ErrBadOption {
		t.Fatalf("重复新增应报错：%v", err)
	}
	if err := v.Apply(FileMeta{Name: "a.sst"}, false); err != nil {
		t.Fatal(err)
	}
	if v.Edits() != 2 || len(v.Files()) != 0 {
		t.Fatalf("编辑计数不对：%d %d", v.Edits(), len(v.Files()))
	}
	if err := v.Apply(FileMeta{Name: "zzz.sst"}, false); err != model.ErrNotFound {
		t.Fatalf("删除不存在应报错：%v", err)
	}
}
