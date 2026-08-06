package runner

import "math"

// IntField reads an integer field out of a decoded REST object. It exists
// because encoding/json decodes all JSON numbers as float64, never int, so a
// direct m[key].(int) type assertion on API response data always fails and
// returns the zero value instead of panicking or erroring. Callers that use
// IDs read this way to write related records to NetBox would otherwise
// silently attach objects to ID 0 rather than failing loudly.
//
// A value that decodes as a non-integral float64 (e.g. 1.5) is treated as
// absent: IntField returns (0, false) rather than truncating. Truncating
// would silently swap in a different, valid-looking ID, which for an
// identifier is worse than the caller noticing the field wasn't the int it
// expected.
func IntField(m map[string]any, key string) (int, bool) {
	v, ok := m[key].(float64)
	if !ok || v != math.Trunc(v) {
		return 0, false
	}
	return int(v), true
}
