package sparkray

import (
	"errors"
	"fmt"
	"strings"
)

// Money on the wire is a decimal USD string with up to nine fractional digits.
// Comparisons here use integer nano-dollars, never binary floating point.

const nanosPerUSD = 1_000_000_000

// maxWholeUSDDigits keeps every parsed amount inside int64 nano-dollars.
const maxWholeUSDDigits = 9

var errNotDecimal = errors.New("not a decimal USD amount")

// parseNanoUSD parses a decimal USD string ("0.05", "12", "-1.5") into
// nano-dollars. It accepts an optional leading minus, digits, and at most nine
// fractional digits; anything else — empty, whitespace, exponents, a leading
// plus, more than nine fractional digits — is an error, so an unexpected
// format fails closed instead of being guessed at.
func parseNanoUSD(value string) (int64, error) {
	text := value
	negative := false
	if strings.HasPrefix(text, "-") {
		negative, text = true, text[1:]
	}
	whole, fraction, hasPoint := strings.Cut(text, ".")
	if whole == "" || (hasPoint && fraction == "") || !allDigits(whole) || !allDigits(fraction) {
		return 0, fmt.Errorf("%q is %w", value, errNotDecimal)
	}
	if len(fraction) > 9 {
		return 0, fmt.Errorf("%q has more than nine fractional digits", value)
	}
	whole = strings.TrimLeft(whole, "0")
	if len(whole) > maxWholeUSDDigits {
		return 0, fmt.Errorf("%q is out of range", value)
	}
	var nanos int64
	for _, digit := range whole {
		nanos = nanos*10 + int64(digit-'0')
	}
	nanos *= nanosPerUSD
	scale := int64(nanosPerUSD / 10)
	for _, digit := range fraction {
		nanos += int64(digit-'0') * scale
		scale /= 10
	}
	if negative {
		nanos = -nanos
	}
	return nanos, nil
}

func allDigits(text string) bool {
	for _, r := range text {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// formatNanoUSD renders nano-dollars as a plain decimal string without
// trailing fractional zeros.
func formatNanoUSD(nanos int64) string {
	sign := ""
	if nanos < 0 {
		sign, nanos = "-", -nanos
	}
	whole, fraction := nanos/nanosPerUSD, nanos%nanosPerUSD
	if fraction == 0 {
		return fmt.Sprintf("%s%d", sign, whole)
	}
	return strings.TrimRight(fmt.Sprintf("%s%d.%09d", sign, whole, fraction), "0")
}
