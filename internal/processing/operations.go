package processing

import (
	"context"
	"fmt"
)

// InventoryPolicy is a local quantity check. It does not reserve stock in an
// external warehouse system.
type InventoryPolicy struct{ MaxQuantityPerSKU int32 }

func (InventoryPolicy) Name() string { return "inventory_policy" }

func (i InventoryPolicy) Execute(ctx context.Context, input Input) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{Operation: i.Name(), Required: true}, err
	}
	limit := i.MaxQuantityPerSKU
	if limit <= 0 {
		limit = 100
	}
	for _, item := range input.Items {
		if item.Quantity > limit {
			return Outcome{
				Operation: i.Name(),
				Required:  true,
				Details:   fmt.Sprintf("quantity exceeds configured limit for %s", item.SKU),
			}, nil
		}
	}
	return Outcome{
		Operation: i.Name(), Required: true, Success: true,
		Details: "quantity policy passed for warehouse " + input.WarehouseID,
	}, nil
}

// DeliveryPolicy validates the data required for a future delivery provider.
// No route calculation or external request is performed here.
type DeliveryPolicy struct{}

func (DeliveryPolicy) Name() string { return "delivery_policy" }

func (d DeliveryPolicy) Execute(ctx context.Context, input Input) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{Operation: d.Name(), Required: true}, err
	}
	if input.WarehouseID == "" || input.Currency == "" || input.TotalAmountMinor <= 0 {
		return Outcome{Operation: d.Name(), Required: true, Details: "delivery input is incomplete"}, nil
	}
	return Outcome{Operation: d.Name(), Required: true, Success: true, Details: "delivery input validated"}, nil
}

// NotificationPreparation builds an optional local result. Sending a real
// notification is outside this service's current scope.
type NotificationPreparation struct{}

func (NotificationPreparation) Name() string { return "notification_preparation" }

func (n NotificationPreparation) Execute(ctx context.Context, input Input) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{Operation: n.Name(), Required: false}, err
	}
	if input.OrderID == "" {
		return Outcome{Operation: n.Name(), Details: "order_id is empty"}, nil
	}
	return Outcome{Operation: n.Name(), Success: true, Details: "notification data prepared"}, nil
}
