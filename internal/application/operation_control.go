package application

//go:generate go tool mockgen -source=../repository/reassignment.go -destination=mock_reassignment_repository_test.go -package=application_test

import (
	"context"
	"fmt"
	"time"

	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
	"github.com/pj-hoakari/tolo-operation/internal/repository"
)

type DirectReassignmentInput struct {
	TenantID      string
	EventID       string
	StaffUserID   string
	TargetKind    domain.TargetKind
	TargetID      string
	RoutePosition *float64
}

type ApplyReassignmentInput struct {
	TenantID       string
	EventID        string
	ReassignmentID string
}

type ListReassignmentsInput struct {
	TenantID string
	EventID  string
}

type OperationControlUseCases interface {
	DirectReassignment(ctx context.Context, input DirectReassignmentInput) (domain.Reassignment, error)
	ApplyReassignment(ctx context.Context, input ApplyReassignmentInput) (domain.Reassignment, error)
	ListReassignments(ctx context.Context, input ListReassignmentsInput) ([]domain.Reassignment, error)
}

type OperationControlService struct {
	reassignments repository.ReassignmentRepository
	states        repository.ConnectionStateRepository
	outbox        repository.OutboxRepository
	transactions  repository.Transactor
	now           func() time.Time
}

func NewOperationControlService(
	reassignments repository.ReassignmentRepository,
	states repository.ConnectionStateRepository,
	outbox repository.OutboxRepository,
	transactions repository.Transactor,
	now func() time.Time,
) *OperationControlService {
	return &OperationControlService{
		reassignments: reassignments,
		states:        states,
		outbox:        outbox,
		transactions:  transactions,
		now:           now,
	}
}

func (s *OperationControlService) DirectReassignment(ctx context.Context, input DirectReassignmentInput) (domain.Reassignment, error) {
	tenantPublicID, eventID, err := requestScope(ctx, input.TenantID, input.EventID)
	if err != nil {
		return domain.Reassignment{}, err
	}

	target, err := domain.NewReassignmentTarget(input.TargetKind, input.TargetID, input.RoutePosition)
	if err != nil {
		return domain.Reassignment{}, err
	}

	reassignment, err := domain.DirectReassignment(tenantPublicID, eventID, input.StaffUserID, target, s.now())
	if err != nil {
		return domain.Reassignment{}, err
	}

	err = s.transactions.WithinTransaction(ctx, func(ctx context.Context) error {
		if err := s.reassignments.Create(ctx, reassignment); err != nil {
			return fmt.Errorf("create reassignment: %w", err)
		}

		return s.deliver(ctx, reassignment)
	})
	if err != nil {
		return domain.Reassignment{}, err
	}

	return reassignment, nil
}

func (s *OperationControlService) ApplyReassignment(ctx context.Context, input ApplyReassignmentInput) (domain.Reassignment, error) {
	tenantPublicID, eventID, err := requestScope(ctx, input.TenantID, input.EventID)
	if err != nil {
		return domain.Reassignment{}, err
	}

	id, err := domain.ParseReassignmentID(input.ReassignmentID)
	if err != nil {
		return domain.Reassignment{}, err
	}

	reassignment, err := s.reassignments.FindByID(ctx, tenantPublicID, id)
	if err != nil {
		return domain.Reassignment{}, fmt.Errorf("find reassignment: %w", err)
	}

	if reassignment.EventID != eventID {
		return domain.Reassignment{}, repository.ErrReassignmentNotFound
	}

	applied, changed := reassignment.Apply()
	if !changed {
		return applied, nil
	}

	err = s.transactions.WithinTransaction(ctx, func(ctx context.Context) error {
		if err := s.reassignments.SaveStatus(ctx, applied); err != nil {
			return fmt.Errorf("save reassignment: %w", err)
		}

		return s.deliver(ctx, applied)
	})
	if err != nil {
		return domain.Reassignment{}, err
	}

	return applied, nil
}

func (s *OperationControlService) deliver(ctx context.Context, reassignment domain.Reassignment) error {
	states, err := s.states.ListByEvent(ctx, reassignment.TenantPublicID, reassignment.EventID)
	if err != nil {
		return fmt.Errorf("list connection states: %w", err)
	}

	recipients := domain.RouteDelivery(domain.SelectRecipients(states), states).Realtime
	if len(recipients) == 0 {
		return nil
	}

	deliveryID, err := domain.NewDeliveryID()
	if err != nil {
		return err
	}

	message, err := domain.NewOutboxMessage(domain.TopicRealtimeDelivery, reassignment.EventID, &operationv1.DeliveryOrder{
		DeliveryId:       string(deliveryID),
		EventId:          reassignment.EventID,
		RecipientUserIds: recipients,
		Payload: &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_Reassignment{
			Reassignment: domain.NewProtoReassignment(reassignment),
		}},
	})
	if err != nil {
		return err
	}

	if err := s.outbox.Enqueue(ctx, message); err != nil {
		return fmt.Errorf("enqueue %s: %w", message.Topic, err)
	}

	return nil
}

func (s *OperationControlService) ListReassignments(ctx context.Context, input ListReassignmentsInput) ([]domain.Reassignment, error) {
	tenantPublicID, eventID, err := requestScope(ctx, input.TenantID, input.EventID)
	if err != nil {
		return nil, err
	}

	reassignments, err := s.reassignments.ListCurrent(ctx, tenantPublicID, eventID)
	if err != nil {
		return nil, fmt.Errorf("list reassignments: %w", err)
	}

	return reassignments, nil
}
