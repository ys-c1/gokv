// Package groupcommit 做组提交合并。
package groupcommit

// Request 是一次提交请求。
type Request struct {
	ID    int
	Bytes int
}

// Plan 把请求切成组，返回每组包含的请求数与总字节。
func Plan(reqs []Request, maxBytes int) ([]int, []int, error) {
	if maxBytes <= 0 {
		return nil, nil, errBad()
	}
	var counts, bytesOut []int
	curN, curB := 0, 0
	for _, r := range reqs {
		if r.Bytes < 0 {
			return nil, nil, errBad()
		}
		if curB+r.Bytes > maxBytes && curN > 0 {
			counts = append(counts, curN)
			bytesOut = append(bytesOut, curB)
			curN, curB = 0, 0
		}
		curN++
		curB += r.Bytes
	}
	if curN > 0 {
		counts = append(counts, curN)
		bytesOut = append(bytesOut, curB)
	}
	return counts, bytesOut, nil
}

type badErr struct{}

func (badErr) Error() string { return "参数非法" }
func errBad() error          { return badErr{} }
