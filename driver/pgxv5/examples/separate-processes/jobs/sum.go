package jobs

import "github.com/kirimatt/goncordia/v2/future"

type SumArgs struct {
	A int `json:"a"`
	B int `json:"b"`
}

func (SumArgs) Kind() string { return "sum" }

var Sum = future.Define[SumArgs, int]()
