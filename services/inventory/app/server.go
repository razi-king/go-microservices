package app

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	inventoryv1 "github.com/razi-king/go-microservices/gen/inventory/v1"
)

// Server implements the generated inventoryv1.InventoryServiceServer interface.
//
// Embedding UnimplementedInventoryServiceServer is required by protoc-gen-go-grpc:
// if the .proto later gains a method we have not written yet, the build still
// works and the new method answers "Unimplemented" instead of crashing.
type Server struct {
	inventoryv1.UnimplementedInventoryServiceServer
	store *Store
}

func NewServer(s *Store) *Server { return &Server{store: s} }

func (s *Server) GetAvailability(_ context.Context, req *inventoryv1.GetAvailabilityRequest) (*inventoryv1.Availability, error) {
	capacity, available, err := s.store.Availability(req.GetFlightId())
	if err != nil {
		return nil, toStatus(err)
	}
	return &inventoryv1.Availability{FlightId: req.GetFlightId(), Capacity: int32(capacity), Available: int32(available)}, nil
}

func (s *Server) ReserveSeats(_ context.Context, req *inventoryv1.ReserveSeatsRequest) (*inventoryv1.ReserveSeatsResponse, error) {
	remaining, replayed, err := s.store.Reserve(req.GetReservationId(), req.GetFlightId(), int(req.GetSeats()))
	if err != nil {
		return nil, toStatus(err)
	}
	return &inventoryv1.ReserveSeatsResponse{ReservationId: req.GetReservationId(), Remaining: int32(remaining), Replayed: replayed}, nil
}

func (s *Server) ReleaseSeats(_ context.Context, req *inventoryv1.ReleaseSeatsRequest) (*inventoryv1.ReleaseSeatsResponse, error) {
	return &inventoryv1.ReleaseSeatsResponse{Released: s.store.Release(req.GetReservationId())}, nil
}

// toStatus maps domain errors to gRPC STATUS CODES (gRPC's equivalent of HTTP
// status codes). Clients branch on codes, not on message text: booking-service
// retries Unavailable/DeadlineExceeded but never FailedPrecondition, because
// retrying "not enough seats" cannot help.
func toStatus(err error) error {
	switch {
	case errors.Is(err, ErrUnknownFlight):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrNotEnoughSeats):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrBadRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrReservationMismatch):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
