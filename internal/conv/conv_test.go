package conv

import (
	"encoding/json"
	"testing"
)

func TestStringHandlesScalars(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{nil, ""},
		{"text", "text"},
		{[]byte("bytes"), "bytes"},
		{42, "42"},
		{3.5, "3.5"},
		{true, "true"},
	}
	for _, tc := range cases {
		if got := String(tc.in); got != tc.want {
			t.Errorf("String(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestIntAcceptsEveryNumericShape(t *testing.T) {
	cases := []struct {
		in   any
		want int
	}{
		{7, 7},
		{int32(7), 7},
		{int64(7), 7},
		{uint(7), 7},
		{uint64(7), 7},
		{float64(7.9), 7},
		{float32(7.9), 7},
		{"7", 7},
		{"7.9", 7},
		{json.Number("7"), 7},
		{json.Number("7.9"), 7},
	}
	for _, tc := range cases {
		if got := Int(tc.in); got != tc.want {
			t.Errorf("Int(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestIntReturnsZeroForGarbage(t *testing.T) {
	for _, in := range []any{"", "abc", nil, struct{}{}, true} {
		if got := Int(in); got != 0 {
			t.Errorf("Int(%v) = %d, want 0", in, got)
		}
	}
}

func TestDecimalKeepsPrecision(t *testing.T) {
	got, err := Decimal("19.99")
	if err != nil {
		t.Fatalf("Decimal: %v", err)
	}
	if got.String() != "19.99" {
		t.Fatalf("got %s", got)
	}

	fromInt, err := Decimal(20)
	if err != nil {
		t.Fatalf("Decimal: %v", err)
	}
	if fromInt.String() != "20" {
		t.Fatalf("got %s", fromInt)
	}
}

func TestDecimalRejectsUnconvertibleInput(t *testing.T) {
	if _, err := Decimal(struct{}{}); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := Decimal("not-money"); err == nil {
		t.Fatal("expected an error for a malformed decimal string")
	}
}
