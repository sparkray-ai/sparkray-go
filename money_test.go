package sparkray

import "testing"

func TestParseNanoUSD(t *testing.T) {
	valid := map[string]int64{
		"0":            0,
		"0.05":         50_000_000,
		"0.050000000":  50_000_000,
		"12":           12_000_000_000,
		"1.000000001":  1_000_000_001,
		"-1.5":         -1_500_000_000,
		"007.10":       7_100_000_000,
		"999999999.99": 999_999_999_990_000_000,
	}
	for text, want := range valid {
		got, err := parseNanoUSD(text)
		if err != nil || got != want {
			t.Errorf("parseNanoUSD(%q) = %d, %v; want %d", text, got, err, want)
		}
	}
	for _, text := range []string{"", " ", "1.", ".5", "+1", "1e3", "0x10", "1,5", "1.0000000001", "1000000000", "--1", "1 ", "NaN"} {
		if _, err := parseNanoUSD(text); err == nil {
			t.Errorf("parseNanoUSD(%q) succeeded", text)
		}
	}
}

func TestDecimalComparisonIsExact(t *testing.T) {
	// In binary floating point 0.1 + 0.2 > 0.3; in nano-dollars they are equal.
	a, _ := parseNanoUSD("0.1")
	b, _ := parseNanoUSD("0.2")
	c, _ := parseNanoUSD("0.3")
	if a+b != c {
		t.Error("decimal arithmetic is not exact")
	}
}
