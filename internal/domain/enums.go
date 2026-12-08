// Package domain holds the pure business vocabulary: entities, money, events
// and errors. It imports nothing from infrastructure so the rules stay portable.
package domain

import "strings"

// OrderStatus is the lifecycle state of an order.
type OrderStatus string

const (
	StatusDraft     OrderStatus = "draft"
	StatusPlaced    OrderStatus = "placed"
	StatusReserved  OrderStatus = "reserved"
	StatusShipped   OrderStatus = "shipped"
	StatusCancelled OrderStatus = "cancelled"
)

// IsTerminal reports whether no further transition is possible.
func (s OrderStatus) IsTerminal() bool {
	return s == StatusShipped || s == StatusCancelled
}

// ParseOrderStatus validates a wire value.
func ParseOrderStatus(raw string) (OrderStatus, error) {
	status := OrderStatus(strings.ToLower(raw))
	if _, ok := Transitions[status]; !ok {
		return "", NewValidationError("unknown order status", Field("status", raw))
	}
	return status, nil
}

// Transitions is the legal state machine. Anything not listed is rejected by the
// domain layer, not by an adapter.
var Transitions = map[OrderStatus]map[OrderStatus]bool{
	StatusDraft:     {StatusPlaced: true, StatusCancelled: true},
	StatusPlaced:    {StatusReserved: true, StatusCancelled: true},
	StatusReserved:  {StatusShipped: true, StatusCancelled: true},
	StatusShipped:   {},
	StatusCancelled: {},
}

// Role is the coarse identity carried by a token.
type Role string

const (
	RoleViewer   Role = "viewer"
	RoleOperator Role = "operator"
	RoleAdmin    Role = "admin"
)

// ParseRole validates a role string.
func ParseRole(raw string) (Role, error) {
	switch Role(raw) {
	case RoleViewer, RoleOperator, RoleAdmin:
		return Role(raw), nil
	default:
		return "", NewValidationError("unknown role", Field("role", raw))
	}
}

// Currency is a supported ISO-4217 code.
type Currency string

const (
	CurrencyUSD Currency = "USD"
	CurrencyEUR Currency = "EUR"
	CurrencyCOP Currency = "COP"
)

// ParseCurrency validates a currency code.
func ParseCurrency(raw string) (Currency, error) {
	switch Currency(strings.ToUpper(raw)) {
	case CurrencyUSD, CurrencyEUR, CurrencyCOP:
		return Currency(strings.ToUpper(raw)), nil
	default:
		return "", NewValidationError("unsupported currency", Field("currency", raw))
	}
}

// Exponent is the number of decimal places money in this currency carries.
func (c Currency) Exponent() int32 {
	if c == CurrencyCOP {
		return 0
	}
	return 2
}
