package api

import (
	"encoding/json"
	"testing"
)

func TestExactMoney(t *testing.T) {
	for _, test := range []struct {
		raw, canonical string
		cents          Cents
	}{
		{"12.30", "12.3", 1230}, {"0.01", "0.01", 1}, {"1e-2", "0.01", 1}, {"1000.00", "1000", 100000},
		{"9999999999.99", "9999999999.99", maxPrice}, {"1.2000", "1.2", 120},
	} {
		var amount Cents
		if err := json.Unmarshal([]byte(test.raw), &amount); err != nil || amount != test.cents {
			t.Fatalf("%s: %d %v", test.raw, amount, err)
		}
		raw, err := json.Marshal(amount)
		if err != nil || string(raw) != test.canonical {
			t.Fatalf("noncanonical %q %v", raw, err)
		}
	}
	for _, raw := range []string{"0", "null", "-1", "0.001", "1.0000000000000001", "9999999999.999", "10000000000", "1e99999999", "1e-1000", `"1"`} {
		var amount Cents
		if json.Unmarshal([]byte(raw), &amount) == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
