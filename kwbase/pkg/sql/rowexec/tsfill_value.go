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
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"github.com/cockroachdb/apd"
)

// bigTimeDistance is an absolute nanosecond distance. It stays exact outside
// the range of time.Duration and time.UnixNano.
type bigTimeDistance struct {
	big.Int
}

// tsFillDistance returns the absolute nanosecond distance between a and b.
// Seconds and nanoseconds are subtracted separately so the difference does
// not overflow a time.Duration.
func tsFillDistance(a, b time.Time) *bigTimeDistance {
	var x, y big.Int
	x.SetInt64(a.Unix())
	y.SetInt64(b.Unix())
	x.Sub(&x, &y)
	x.Mul(&x, big.NewInt(1000000000))
	x.Add(&x, big.NewInt(int64(a.Nanosecond()-b.Nanosecond())))
	return &bigTimeDistance{*new(big.Int).Abs(&x)}
}

// within reports whether the distance is at most limit milliseconds.
// A zero limit means the distance is unbounded.
func (d *bigTimeDistance) within(ms int64) bool {
	if ms == 0 {
		return true
	}
	limit := new(big.Int).Mul(big.NewInt(ms), big.NewInt(1000000))
	return d.Int.Cmp(limit) <= 0
}

// Cmp compares two absolute distances. The result follows big.Int.Cmp.
func (d *bigTimeDistance) Cmp(other *bigTimeDistance) int {
	return d.Int.Cmp(&other.Int)
}

// tsFillNumeric reports whether LINEAR can interpolate values of t.
func tsFillNumeric(t *types.T) bool {
	f := t.Family()
	return f == types.IntFamily || f == types.FloatFamily || f == types.DecimalFamily
}

// tsFillWorkSize estimates the workspace required to interpolate one gap
// between original values a and b. The estimate is an upper bound reserved
// before the partition is scanned.
func tsFillWorkSize(a, b tree.Datum) int64 {
	size := int64(16384)
	for _, d := range []tree.Datum{a, b} {
		if n, ok := d.(*tree.DDecimal); ok {
			e := int64(n.Exponent)
			if e < 0 {
				e = -e
			}
			size += e*16 + int64(n.Coeff.BitLen())*8
		}
	}
	return size
}

// tsFillPow10 returns 10^n. n must be non-negative.
func tsFillPow10(n int64) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil)
}

// tsFillRat converts a finite numeric datum to an exact rational.
// NaN, infinities, and non-finite decimals cannot be interpolated.
func tsFillRat(d tree.Datum) (*big.Rat, bool) {
	switch v := d.(type) {
	case *tree.DInt:
		return new(big.Rat).SetInt64(int64(*v)), true
	case *tree.DFloat:
		if math.IsNaN(float64(*v)) || math.IsInf(float64(*v), 0) {
			return nil, false
		}
		return new(big.Rat).SetFloat64(float64(*v)), true
	case *tree.DDecimal:
		if v.Form != apd.Finite {
			return nil, false
		}
		n := new(big.Int).Set(&v.Coeff)
		if v.Negative {
			n.Neg(n)
		}
		r := new(big.Rat).SetInt(n)
		if v.Exponent >= 0 {
			r.Mul(r, new(big.Rat).SetInt(tsFillPow10(int64(v.Exponent))))
		} else {
			r.Quo(r, new(big.Rat).SetInt(tsFillPow10(-int64(v.Exponent))))
		}
		return r, true
	}
	return nil, false
}

// tsFillInterpolate performs a single rounding of the exact weighted result.
// Distances have nanosecond precision without UnixNano or time.Sub overflow.
func tsFillInterpolate(
	typ *types.T, left, right tree.Datum, ld, rd *bigTimeDistance,
) (tree.Datum, error) {
	a, ok := tsFillRat(left)
	if !ok {
		return tree.DNull, nil
	}
	b, ok := tsFillRat(right)
	if !ok {
		return tree.DNull, nil
	}
	a.Mul(a, new(big.Rat).SetInt(&rd.Int))
	b.Mul(b, new(big.Rat).SetInt(&ld.Int))
	span := new(big.Int).Add(&ld.Int, &rd.Int)
	if ld.Sign() <= 0 || rd.Sign() <= 0 {
		return nil, pgerror.New(pgcode.InvalidParameterValue, "invalid FILL interpolation weights")
	}
	a.Add(a, b)
	a.Quo(a, new(big.Rat).SetInt(span))
	overflow := func() (tree.Datum, error) {
		return nil, pgerror.New(pgcode.NumericValueOutOfRange, "FILL interpolation out of range")
	}
	switch typ.Family() {
	case types.IntFamily:
		n := new(big.Int).Quo(a.Num(), a.Denom())
		if !n.IsInt64() {
			return overflow()
		}
		value := n.Int64()
		w := typ.Width()
		if w > 0 && w < 64 &&
			(value < -(int64(1)<<uint(w-1)) || value > (int64(1)<<uint(w-1))-1) {
			return overflow()
		}
		return tree.NewDInt(tree.DInt(value)), nil
	case types.FloatFamily:
		var value float64
		if typ.Width() == 32 {
			f, _ := a.Float32()
			value = float64(f)
		} else {
			value, _ = a.Float64()
		}
		if math.IsInf(value, 0) {
			return overflow()
		}
		return tree.NewDFloat(tree.DFloat(value)), nil
	case types.DecimalFamily:
		return tsFillDecimal(a, typ)
	}
	return tree.DNull, nil
}

// tsFillDecimal rounds the rational directly at its final decimal scale. It
// never rounds first to DecimalCtx precision before applying DECIMAL(p,s).
func tsFillDecimal(r *big.Rat, typ *types.T) (tree.Datum, error) {
	if r.Sign() == 0 {
		d := &tree.DDecimal{}
		if typ.Precision() > 0 {
			d.Exponent = -typ.Scale()
		}
		return d, nil
	}
	n := new(big.Int).Abs(r.Num())
	den := new(big.Int).Set(r.Denom())
	exponent := int64(0)
	if typ.Precision() > 0 {
		exponent = -int64(typ.Scale())
	} else {
		// floor(log10(abs(r))) from decimal digit counts, corrected exactly.
		digits := int64(len(n.String()) - len(den.String()))
		var cmp int
		if digits >= 0 {
			cmp = n.Cmp(new(big.Int).Mul(den, tsFillPow10(digits)))
		} else {
			cmp = new(big.Int).Mul(n, tsFillPow10(-digits)).Cmp(den)
		}
		if cmp < 0 {
			digits--
		}
		exponent = digits - int64(tree.DecimalCtx.Precision) + 1
	}
	if exponent >= 0 {
		den.Mul(den, tsFillPow10(exponent))
	} else {
		n.Mul(n, tsFillPow10(-exponent))
	}
	var coeff, rem big.Int
	coeff.QuoRem(n, den, &rem)
	// DecimalCtx currently specifies RoundHalfUp. Copy its policy, never mutate
	// the global context; exact integer division avoids intermediate exponent traps.
	if new(big.Int).Lsh(&rem, 1).Cmp(den) >= 0 {
		coeff.Add(&coeff, big.NewInt(1))
	}
	if typ.Precision() == 0 && int64(len(coeff.String())) > int64(tree.DecimalCtx.Precision) {
		coeff.Quo(&coeff, big.NewInt(10))
		exponent++
	}
	out := &tree.DDecimal{}
	out.Coeff.Set(&coeff)
	out.Exponent = int32(exponent)
	out.Negative = r.Sign() < 0
	adjusted := exponent + int64(len(coeff.String())) - 1
	if adjusted > int64(tree.DecimalCtx.MaxExponent) ||
		adjusted < int64(tree.DecimalCtx.MinExponent) ||
		typ.Precision() > 0 && int64(len(coeff.String())) > int64(typ.Precision()) {
		return nil, pgerror.New(pgcode.NumericValueOutOfRange, "FILL decimal interpolation out of range")
	}
	return out, nil
}
