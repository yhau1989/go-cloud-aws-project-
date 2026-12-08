package api

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/samuel/orderflow/internal/domain"
)

func TestToOrderResponseHidesStorageKeys(t *testing.T) {
	order, err := domain.NewOrder("cust-1", domain.CurrencyUSD)
	if err != nil {
		t.Fatalf("NewOrder: %v", err)
	}
	price, err := domain.ParseMoney("5", domain.CurrencyUSD)
	if err != nil {
		t.Fatalf("ParseMoney: %v", err)
	}
	if err := order.AddLine("SKU-1", 2, price); err != nil {
		t.Fatalf("AddLine: %v", err)
	}

	payload, err := json.Marshal(toOrderResponse(order))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	encoded := string(payload)

	for _, forbidden := range []string{"\"pk\"", "\"sk\"", "gsi1pk", "gsi1sk", "\"source\"", "CUSTOMER#"} {
		if strings.Contains(encoded, forbidden) {
			t.Errorf("response leaks %s: %s", forbidden, encoded)
		}
	}
	if !strings.Contains(encoded, "\"total_amount\":\"10.00\"") {
		t.Errorf("total_amount is wrong: %s", encoded)
	}
}

func TestToOrderResponseMarksLinesWithCurrency(t *testing.T) {
	order, err := domain.NewOrder("cust-1", domain.CurrencyEUR)
	if err != nil {
		t.Fatalf("NewOrder: %v", err)
	}
	price, err := domain.ParseMoney("7", domain.CurrencyEUR)
	if err != nil {
		t.Fatalf("ParseMoney: %v", err)
	}
	if err := order.AddLine("SKU-1", 1, price); err != nil {
		t.Fatalf("AddLine: %v", err)
	}

	response := toOrderResponse(order)
	if len(response.Lines) != 1 {
		t.Fatalf("lines = %d", len(response.Lines))
	}
	if response.Lines[0].Currency != "EUR" || response.Lines[0].UnitPrice != "7.00" {
		t.Fatalf("line = %+v", response.Lines[0])
	}
}
