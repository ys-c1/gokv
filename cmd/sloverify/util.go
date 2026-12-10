package main

import (
	"path/filepath"
	"strconv"
	"strings"
)

func splitLines(s string) []string { return strings.Split(s, "\n") }

func hasPrefix(s, p string) bool { return strings.HasPrefix(s, p) }

// parseKBFields 解析 "/proc/meminfo" 行（如 "MemTotal: 7837124 kB"）的 kB 数值。
func parseKBFields(line string) int64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	v, _ := strconv.ParseInt(fields[1], 10, 64)
	return v
}

func dirOf(path string) string {
	d := filepath.Dir(path)
	if d == "." || d == "" {
		return ""
	}
	return d
}
