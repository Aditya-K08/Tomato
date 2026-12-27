package api

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// Cents is the integer representation of a NUMERIC(12,2) price. The public
// JSON number stays in major units, including in the idempotency digest.
type Cents int64

const maxPrice Cents = 999_999_999_999

func validTotal(c Cents) bool { return c > 0 && c <= maxPrice }

func (c *Cents) UnmarshalJSON(raw []byte) error {
	invalid := errors.New("expected a positive amount in whole cents")
	// encoding/json validates the number grammar. Bound the exponent before
	// exact rational conversion to keep the work independent of its magnitude.
	if len(raw) == 0 || len(raw) > 64 || raw[0] < '0' || raw[0] > '9' {
		return invalid
	}
	if i := bytes.IndexAny(raw, "eE"); i >= 0 {
		exp, err := strconv.Atoi(string(raw[i+1:]))
		if err != nil || exp < -64 || exp > 64 {
			return invalid
		}
	}
	value, ok := new(big.Rat).SetString(string(raw))
	if !ok {
		return invalid
	}
	value.Mul(value, big.NewRat(100, 1))
	if !value.IsInt() || !value.Num().IsInt64() {
		return invalid
	}
	result := Cents(value.Num().Int64())
	if !validTotal(result) {
		return invalid
	}
	*c = result
	return nil
}

func (c Cents) MarshalJSON() ([]byte, error) {
	if c < 0 || c > maxPrice {
		return nil, errors.New("price out of range")
	}
	value := fmt.Sprintf("%d.%02d", c/100, c%100)
	return []byte(strings.TrimSuffix(strings.TrimRight(value, "0"), ".")), nil
}
