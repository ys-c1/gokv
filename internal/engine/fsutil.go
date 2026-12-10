package engine

import (
	"os"

	"gokv/internal/wal"
)

func createWAL(path string) (*wal.WAL, error) { return wal.Create(path) }

func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
