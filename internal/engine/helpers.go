package engine

import (
	"fmt"
	"os"
)

func sprintfSST(fid uint64) string { return fmt.Sprintf("%06d.sst", fid) }

func removeFile(p string) error { return os.Remove(p) }
