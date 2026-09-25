package runner

import (
	"strconv"
	"strings"
)

// Comma formats n with thousands separators, e.g. 34816 -> "34,816". Go's
// fmt package has no equivalent to Python's "{:,}" verb, which the Python
// examples used throughout.
func Comma[T ~int | ~int64](n T) string {
	s := strconv.FormatInt(int64(n), 10)
	sign := ""
	if strings.HasPrefix(s, "-") {
		sign, s = "-", s[1:]
	}

	var b strings.Builder
	b.WriteString(sign)
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	return b.String()
}
