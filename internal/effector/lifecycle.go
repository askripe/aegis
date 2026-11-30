package effector

import "context"

// DeliverySource fetches no more than max deliveries on demand.
type DeliverySource interface {
	Receive(context.Context, int) ([]Delivery, error)
	Close() error
}
