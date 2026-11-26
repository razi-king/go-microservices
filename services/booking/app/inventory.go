package app

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	inventoryv1 "github.com/razi-king/go-microservices/gen/inventory/v1"
	"github.com/razi-king/go-microservices/pkg/retry"
)

// Inventory is what booking-service needs from inventory-service. The service
// depends on this small interface, not on gRPC, so tests can use a fake.
type Inventory interface {
	Reserve(ctx context.Context, reservationID, flightID string, seats int) (remaining int, err error)
	Release(ctx context.Context, reservationID string) error
	Availability(ctx context.Context, flightID string) (capacity, available int, err error)
}

// GRPCInventory implements Inventory with the generated gRPC client.
type GRPCInventory struct {
	client      inventoryv1.InventoryServiceClient
	callTimeout time.Duration
	policy      retry.Policy
}

// NewGRPCInventory wraps a gRPC client with timeouts and retries.
func NewGRPCInventory(c inventoryv1.InventoryServiceClient) *GRPCInventory {
	return &GRPCInventory{
		client:      c,
		callTimeout: 800 * time.Millisecond, // EVERY network call gets a deadline: never wait forever
		policy: retry.Policy{
			Attempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second,
			// Retry only TRANSIENT failures. Unavailable = could not connect;
			// DeadlineExceeded = no answer in time. Both may succeed next time.
			// NotFound or FailedPrecondition ("sold out") will not.
			Retryable: func(err error) bool {
				c := status.Code(err)
				return c == codes.Unavailable || c == codes.DeadlineExceeded
			},
		},
	}
}

// Reserve is SAFE to retry because the server is idempotent per reservation id:
// if the first attempt succeeded but its answer was lost, the retry gets the
// same result instead of a second reservation.
func (g *GRPCInventory) Reserve(ctx context.Context, id, flightID string, seats int) (int, error) {
	var remaining int
	err := g.policy.Do(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, g.callTimeout) // per-ATTEMPT deadline
		defer cancel()
		resp, err := g.client.ReserveSeats(ctx, &inventoryv1.ReserveSeatsRequest{ReservationId: id, FlightId: flightID, Seats: int32(seats)})
		if err == nil {
			remaining = int(resp.GetRemaining())
		}
		return err
	})
	return remaining, mapErr(err)
}

func (g *GRPCInventory) Release(ctx context.Context, id string) error {
	return mapErr(g.policy.Do(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, g.callTimeout)
		defer cancel()
		_, err := g.client.ReleaseSeats(ctx, &inventoryv1.ReleaseSeatsRequest{ReservationId: id})
		return err
	}))
}

func (g *GRPCInventory) Availability(ctx context.Context, flightID string) (int, int, error) {
	var a *inventoryv1.Availability
	err := g.policy.Do(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, g.callTimeout)
		defer cancel()
		var err error
		a, err = g.client.GetAvailability(ctx, &inventoryv1.GetAvailabilityRequest{FlightId: flightID})
		return err
	})
	if err != nil {
		return 0, 0, mapErr(err)
	}
	return int(a.GetCapacity()), int(a.GetAvailable()), nil
}

// mapErr turns gRPC status codes back into this service's errors, so nothing
// above this file needs to know gRPC exists.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.NotFound:
		return ErrUnknownFlight
	case codes.FailedPrecondition:
		return ErrSoldOut
	case codes.InvalidArgument:
		return ErrInvalid
	case codes.Unavailable, codes.DeadlineExceeded:
		return ErrInventoryDown
	default:
		return err
	}
}
