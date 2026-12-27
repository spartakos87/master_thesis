package main

import (
	"math"
	"math/cmplx"
	"sync"
)

// All study periods divide 600. Mixed radices avoid padding (which would
// change DC) and the plans are shared read-only by all meter goroutines.
type transform struct {
	n, radix int
	roots    []complex128
	child    *transform
}

var transforms sync.Map

func planFFT(n int) *transform {
	if p, ok := transforms.Load(n); ok {
		return p.(*transform)
	}
	t := &transform{n: n}
	if n > 1 {
		t.radix = 2
		for n%t.radix != 0 {
			t.radix++
		}
		t.child = planFFT(n / t.radix)
		t.roots = make([]complex128, n)
		for i := range t.roots {
			t.roots[i] = cmplx.Exp(complex(0, -2*math.Pi*float64(i)/float64(n)))
		}
	}
	cached, _ := transforms.LoadOrStore(n, t)
	return cached.(*transform)
}

func (t *transform) forward(x []float64, stride int, out, work []complex128) {
	if t.n == 1 {
		out[0] = complex(x[0], 0)
		return
	}
	m := t.child.n
	for j := 0; j < t.radix; j++ {
		t.child.forward(x[j*stride:], stride*t.radix, work[j*m:], out[j*m:])
	}
	for k := 0; k < t.n; k++ {
		sum := work[k%m]
		for j := 1; j < t.radix; j++ {
			sum += t.roots[j*k%t.n] * work[j*m+k%m]
		}
		out[k] = sum
	}
}

// Bins are contiguous positive frequencies 1..K in units of W, with
// complex phase. DC = mean_w is separate. Nyquist occurs only once.
type spectrum struct {
	N    int          `json:"n"`
	Mean float64      `json:"mean_w"`
	Bins [][2]float64 `json:"bins"`
}

func encodeSpectrum(x []float64, k int) *spectrum {
	n := len(x)
	out, work := make([]complex128, n), make([]complex128, n)
	planFFT(n).forward(x, 1, out, work)
	s := &spectrum{N: n, Mean: real(out[0]) / float64(n), Bins: make([][2]float64, k)}
	for j := 1; j <= k; j++ {
		v := out[j] / complex(float64(n), 0)
		if 2*j == n {
			v = complex(real(v), 0)
		}
		s.Bins[j-1] = [2]float64{real(v), imag(v)}
	}
	return s
}

func spectralArm(arm string) bool {
	return arm == "E9" || selective(arm) || arm == "E11"
}
func selective(arm string) bool {
	switch arm {
	case "E10", "E10R", "E13", "E14", "E15", "OPT", "OPT-R", "OPT-F", "OPT-FR":
		return true
	}
	return false
}
func validPeriod(n int) bool { return n == 10 || n == 30 || n == 60 || n == 300 || n == window }

func (p policy) valid(arm string) bool {
	if p.Features {
		return (arm == "OPT-F" || arm == "OPT-FR") && p.K == 0 && !p.Summary && validPeriod(p.Interval)
	}
	if p.K < 0 || p.K > p.Interval/2 || p.Summary && p.K != 0 {
		return false
	}
	if selective(arm) {
		return validPeriod(p.Interval) || p.Interval == 1 && !p.Summary
	}
	if p.K != 0 {
		return false
	}
	if p.Summary {
		return arm == "E8" && p.Interval == window
	}
	return p.Interval == 1 || p.Interval == 10 || p.Interval == 30 || p.Interval == 60
}

// Apply a command only at the start of an aligned frame. No frame can
// straddle the ten-minute boundary, even during a downgrade or expiry.
func (p policy) nextFrame(next policy, sec int) policy {
	if sec%next.Interval == 0 {
		return next
	}
	if p.Interval > 0 && sec%p.Interval == 0 && p.Interval < next.Interval {
		return p
	}
	return policy{Interval: 1}
}
