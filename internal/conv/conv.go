// Package conv coerces loosely-typed values (JSON numbers, DynamoDB attribute
// values) into the concrete types the domain expects.
package conv

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/shopspring/decimal"
)

// String renders any scalar-ish value as a string.
func String(v any) string {
	switch value := v.(type) {
	case nil:
		return ""
	case string:
		return value
	case []byte:
		return string(value)
	case fmt.Stringer:
		return value.String()
	default:
		return fmt.Sprintf("%v", value)
	}
}

// Int coerces a value into an int, tolerating JSON's float64 representation.
func Int(v any) int {
	switch value := v.(type) {
	case int:
		return value
	case int32:
		return int(value)
	case int64:
		return int(value)
	case uint:
		return int(value)
	case uint64:
		return int(value)
	case float64:
		return int(value)
	case float32:
		return int(value)
	case string:
		n, err := strconv.Atoi(value)
		if err != nil {
			f, ferr := strconv.ParseFloat(value, 64)
			if ferr != nil {
				return 0
			}
			return int(f)
		}
		return n
	case json.Number:
		n, err := value.Int64()
		if err != nil {
			f, ferr := value.Float64()
			if ferr != nil {
				return 0
			}
			return int(f)
		}
		return int(n)
	default:
		return 0
	}
}

// Decimal coerces a value into a decimal without ever going through float
// formatting for the common string/int cases.
func Decimal(v any) (decimal.Decimal, error) {
	switch value := v.(type) {
	case decimal.Decimal:
		return value, nil
	case string:
		return decimal.NewFromString(value)
	case []byte:
		return decimal.NewFromString(string(value))
	case int:
		return decimal.NewFromInt(int64(value)), nil
	case int32:
		return decimal.NewFromInt(int64(value)), nil
	case int64:
		return decimal.NewFromInt(value), nil
	case uint:
		return decimal.NewFromInt(int64(value)), nil
	case uint64:
		return decimal.NewFromInt(int64(value)), nil
	case float64:
		return decimal.NewFromFloat(value), nil
	case float32:
		return decimal.NewFromFloat(float64(value)), nil
	default:
		return decimal.Decimal{}, fmt.Errorf("cannot convert %T to decimal", v)
	}
}
