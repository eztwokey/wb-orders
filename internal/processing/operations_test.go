package processing

import (
	"context"
	"testing"

	"github.com/eztwokey/wb-orders/internal/order"
)

func TestInventoryPolicyRejectsQuantityAboveLimit(t *testing.T) {
	t.Parallel()
	outcome, err := (InventoryPolicy{MaxQuantityPerSKU: 5}).Execute(context.Background(), Input{
		WarehouseID: "warehouse-1",
		Items:       []order.Item{{SKU: "keyboard", Quantity: 6, UnitPriceMinor: 100}},
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if outcome.Success || !outcome.Required {
		t.Fatalf("outcome = %+v, want required business failure", outcome)
	}
}

func TestDeliveryPolicyRejectsIncompleteInput(t *testing.T) {
	t.Parallel()
	outcome, err := (DeliveryPolicy{}).Execute(context.Background(), Input{})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if outcome.Success || !outcome.Required {
		t.Fatalf("outcome = %+v, want required business failure", outcome)
	}
}

func TestLocalPoliciesConfirmValidInput(t *testing.T) {
	t.Parallel()
	processor := New(
		InventoryPolicy{MaxQuantityPerSKU: 5},
		DeliveryPolicy{},
		NotificationPreparation{},
	)
	result, err := processor.Process(context.Background(), Input{
		OrderID:          "order-1",
		WarehouseID:      "warehouse-1",
		Currency:         order.CurrencyRUB,
		TotalAmountMinor: 100,
		Items:            []order.Item{{SKU: "keyboard", Quantity: 1, UnitPriceMinor: 100}},
	})
	if err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	if result.Status != order.StatusConfirmed {
		t.Fatalf("status = %s, want %s", result.Status, order.StatusConfirmed)
	}
}
