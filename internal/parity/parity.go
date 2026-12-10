// Package parity 做单块冗余与重建。
package parity

// Stripe 是一组数据块与冗余块。
type Stripe struct {
	Data   [][]byte
	Parity []byte
}

// Build 计算冗余块：逐字节异或。
func Build(data [][]byte) (Stripe, error) {
	if len(data) == 0 {
		return Stripe{}, nil
	}
	n := len(data[0])
	p := make([]byte, n)
	for _, d := range data {
		if len(d) != n {
			return Stripe{}, errBad()
		}
		for i := 0; i < n; i++ {
			p[i] ^= d[i]
		}
	}
	cp := make([][]byte, len(data))
	for i, d := range data {
		cp[i] = append([]byte(nil), d...)
	}
	return Stripe{Data: cp, Parity: p}, nil
}

// Rebuild 用剩余块与冗余重建第 miss 块。
func (s Stripe) Rebuild(miss int) ([]byte, error) {
	if miss < 0 || miss >= len(s.Data) || len(s.Parity) == 0 {
		return nil, errBad()
	}
	out := append([]byte(nil), s.Parity...)
	for i, d := range s.Data {
		if i == miss {
			continue
		}
		for j := 0; j < len(out) && j < len(d); j++ {
			out[j] ^= d[j]
		}
	}
	return out, nil
}

type badErr struct{}

func (badErr) Error() string { return "参数非法" }
func errBad() error          { return badErr{} }
