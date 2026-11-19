// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package rowexec

import (
	"math"
	"math/big"
	"testing"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

func TestTSFillInterpolate(t *testing.T) {
	defer leaktest.AfterTest(t)()
	integer := func(n int64) tree.Datum { return tree.NewDInt(tree.DInt(n)) }
	decimal := func(s string) tree.Datum { d, err := tree.ParseDDecimal(s); require.NoError(t, err); return d }
	cases := []struct {
		name        string
		typ         *types.T
		left, right tree.Datum
		ld, rd      int64
		want        string
	}{
		{"whole-result-truncation", types.Int, integer(-1), integer(1), 1, 2, "0"},
		{"positive-truncation", types.Int, integer(0), integer(10), 1, 2, "3"},
		{"negative-truncation", types.Int, integer(0), integer(-10), 1, 2, "-3"},
		{"above-float-precision", types.Int, integer(9007199254740993), integer(9007199254740995), 1, 1, "9007199254740994"},
		{"extreme-endpoints", types.Int, integer(math.MinInt64), integer(math.MaxInt64), 1, 1, "0"},
		{"decimal-large-exponent", types.Decimal, decimal("1E2000"), decimal("1E2000"), 1000000000, 1000000000, "1.0000000000000000000E+2000"},
		{"decimal-cancellation", types.Decimal, decimal("1E2000"), decimal("-1E2000"), 1, 1, "0"},
		{"decimal-fixed-scale-no-double-round", types.MakeDecimal(3, 2), decimal("1.234999999999999999999999999999"), decimal("1.234999999999999999999999999999"), 1, 1, "1.23"},
		{"decimal-fixed-scale-half-up", types.MakeDecimal(3, 2), decimal("-1.235"), decimal("-1.235"), 1, 1, "-1.24"},
		{"decimal-zero-scale", types.MakeDecimal(3, 2), decimal("-1"), decimal("1"), 1, 1, "0.00"},
		{"decimal-small-exponent", types.Decimal, decimal("1E-2000"), decimal("1E-2000"), 1, 1, "1.0000000000000000000E-2000"},
		{"decimal-third", types.Decimal, decimal("0"), decimal("1"), 1, 2, "0.33333333333333333333"},
		{"unsupported-string", types.String, tree.NewDString("a"), tree.NewDString("b"), 1, 1, "NULL"},
		{"non-finite", types.Float, tree.NewDFloat(tree.DFloat(math.Inf(1))), tree.NewDFloat(1), 1, 1, "NULL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, err := tsFillInterpolate(tc.typ, tc.left, tc.right, &bigTimeDistance{*big.NewInt(tc.ld)}, &bigTimeDistance{*big.NewInt(tc.rd)})
			require.NoError(t, err)
			require.Equal(t, tc.want, tree.AsString(d))
		})
	}
}
func TestTSFillTimeDistance(t *testing.T) {
	defer leaktest.AfterTest(t)()
	a := time.Date(1, 1, 1, 0, 0, 0, 1, time.UTC)
	b := time.Date(9999, 1, 1, 0, 0, 0, 2, time.UTC)
	d := tsFillDistance(a, b)
	require.True(t, d.Sign() > 0)
	require.True(t, d.within(math.MaxInt64))
	require.False(t, d.within(1))
	require.Equal(t, 0, d.Cmp(tsFillDistance(b, a)))
	require.True(t, tsFillDistance(a, a.Add(time.Millisecond)).within(1))
	require.False(t, tsFillDistance(a, a.Add(time.Millisecond+time.Nanosecond)).within(1))
}
func TestTSFillFloatRounding(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, typ := range []*types.T{types.Float4, types.Float} {
		for _, values := range [][2]float64{{1, 2}, {math.MaxFloat64, -math.MaxFloat64}, {math.SmallestNonzeroFloat64, 0}} {
			if typ.Width() == 32 {
				values[0] = float64(float32(values[0]))
				values[1] = float64(float32(values[1]))
				if math.IsInf(values[0], 0) {
					continue
				}
			}
			a := new(big.Rat).SetFloat64(values[0])
			b := new(big.Rat).SetFloat64(values[1])
			a.Add(a, b)
			a.Quo(a, big.NewRat(2, 1))
			want, _ := a.Float64()
			if typ.Width() == 32 {
				f, _ := a.Float32()
				want = float64(f)
			}
			got, err := tsFillInterpolate(typ, tree.NewDFloat(tree.DFloat(values[0])), tree.NewDFloat(tree.DFloat(values[1])), &bigTimeDistance{*big.NewInt(1)}, &bigTimeDistance{*big.NewInt(1)})
			require.NoError(t, err)
			require.Equal(t, want, float64(*got.(*tree.DFloat)))
		}
	}
}
