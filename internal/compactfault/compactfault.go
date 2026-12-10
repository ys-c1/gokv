// Package compactfault 注入合并中断并评估残留。
package compactfault

// Job 是一次合并。
type Job struct {
	Inputs  int
	Outputs int
	Done    bool
}

// Interrupt 在写出第 at 个输出后中断。
func Interrupt(j Job, at int) Job {
	if at < 0 {
		at = 0
	}
	if at > j.Outputs {
		at = j.Outputs
	}
	return Job{Inputs: j.Inputs, Outputs: at, Done: false}
}

// LostBytes 估算中断导致的重复写字节。
func LostBytes(j Job, reusedBytes int) int {
	if j.Done {
		return 0
	}
	return reusedBytes
}

// Resumable 判断能否从已写部分继续。
func Resumable(j Job) bool { return !j.Done && j.Outputs > 0 && j.Outputs < j.Inputs }
