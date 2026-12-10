//go:build !linux

package main

func peakRSSBytes() int64     { return 0 }
func currentRSSBytes() int64  { return 0 }
func cpuTimeSeconds() float64 { return 0 }
func memTotalMB() int64       { return 0 }
func memAvailableMB() int64   { return 0 }
