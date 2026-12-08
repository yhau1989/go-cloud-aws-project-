package domain

import (
	"github.com/shopspring/decimal"
)

// Money is an amount quantised to its currency's exponent. There is no float in
// the money path: every value is a decimal rounded half-to-even on construction.
type Money struct {
	Amount   decimal.Decimal
	Currency Currency
}

// NewMoney quantises amount to the currency's exponent and rejects negatives.
func NewMoney(amount decimal.Decimal, currency Currency) (Money, error) {
	quantised := amount.RoundBank(currency.Exponent())
	if quantised.IsNegative() {
		return Money{}, NewValidationError("amount must not be negative", Field("amount", quantised.String()))
	}
	return Money{Amount: quantised, Currency: currency}, nil
}

// ZeroMoney is the additive identity for a currency.
func ZeroMoney(currency Currency) Money {
	m, _ := NewMoney(decimal.Zero, currency)
	return m
}

// ParseMoney builds Money from a decimal string, rejecting garbage.
func ParseMoney(raw string, currency Currency) (Money, error) {
	amount, err := decimal.NewFromString(raw)
	if err != nil {
		return Money{}, NewValidationError("invalid decimal amount", Field("raw", raw))
	}
	return NewMoney(amount, currency)
}

// Add returns the sum, refusing to mix currencies.
func (m Money) Add(other Money) (Money, error) {
	if err := m.assertSameCurrency(other); err != nil {
		return Money{}, err
	}
	return NewMoney(m.Amount.Add(other.Amount), m.Currency)
}

// Sub subtracts other, refusing to go negative.
func (m Money) Sub(other Money) (Money, error) {
	if err := m.assertSameCurrency(other); err != nil {
		return Money{}, err
	}
	if other.Amount.GreaterThan(m.Amount) {
		return Money{}, NewValidationError("resulting amount would be negative")
	}
	return NewMoney(m.Amount.Sub(other.Amount), m.Currency)
}

// MulInt scales by an integer quantity; decimal factors are not allowed.
func (m Money) MulInt(factor int) (Money, error) {
	if factor < 0 {
		return Money{}, NewValidationError("quantity must not be negative")
	}
	return NewMoney(m.Amount.Mul(decimal.NewFromInt(int64(factor))), m.Currency)
}

func (m Money) assertSameCurrency(other Money) error {
	if m.Currency != other.Currency {
		return NewValidationError("currency mismatch", Field("left", string(m.Currency)), Field("right", string(other.Currency)))
	}
	return nil
}

// String renders the amount with the currency's fixed precision.
func (m Money) String() string {
	return m.Amount.StringFixed(m.Currency.Exponent())
}

// Equal compares money by amount and currency.
func (m Money) Equal(other Money) bool {
	return m.Currency == other.Currency && m.Amount.Equal(other.Amount)
}
