package main

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sync"
)

// S excludes the closing edge. The receiver inserts links between chunks
// and adds the single wrap-around term once per complete raw run.
type features struct {
	N     int     `json:"n"`
	Mean  float64 `json:"mean_w"`
	M2    float64 `json:"m2"`
	Peak  float64 `json:"max_w"`
	First float64 `json:"first_w"`
	Last  float64 `json:"last_w"`
	S     float64 `json:"s"`
}

func extract(x []float64) *features {
	f := features{First: x[0], Last: x[0]}
	for _, v := range x {
		f.N++
		d := v - f.Mean
		f.Mean += d / float64(f.N)
		f.M2 += d * (v - f.Mean)
		f.Peak = max(f.Peak, v)
		f.S += (v - f.Last) * (v - f.Last)
		f.Last = v
	}
	return &f
}

// zlib over binary64 preserves all IEEE bits. JSON carries the bytes as base64.
type packed struct {
	N    int    `json:"n"`
	Data []byte `json:"data"`
}

var compressors = sync.Pool{New: func() any { return zlib.NewWriter(io.Discard) }}

func pack(x []float64) (*packed, error) {
	var b bytes.Buffer
	w := compressors.Get().(*zlib.Writer)
	defer compressors.Put(w)
	w.Reset(&b)
	if err := binary.Write(w, binary.LittleEndian, x); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return &packed{len(x), b.Bytes()}, nil
}
func (p *packed) unpack() ([]float64, error) {
	if p.N != 30 || len(p.Data) > 1024 {
		return nil, fmt.Errorf("invalid packed frame")
	}
	reader := bytes.NewReader(p.Data)
	r, err := zlib.NewReader(reader)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	x := make([]float64, p.N)
	if err = binary.Read(r, binary.LittleEndian, x); err != nil {
		return nil, err
	}
	var extra [1]byte
	if n, end := r.Read(extra[:]); n != 0 || end != io.EOF || reader.Len() != 0 {
		return nil, fmt.Errorf("bad packed length or checksum")
	}
	for _, v := range x {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("invalid packed reading")
		}
	}
	return x, nil
}
