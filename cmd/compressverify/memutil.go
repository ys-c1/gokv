package main

import "runtime/debug"

// debugFreeOS 把空闲堆页归还 OS，让分阶段测量的 RSS 高水位更贴近真实驻留。
func debugFreeOS() {
	debug.FreeOSMemory()
}
