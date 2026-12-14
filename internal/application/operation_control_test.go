package application_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	kernelv1 "github.com/pj-hoakari/tolo-kernel-proto/gen/tolo/kernel/v1"
	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/application"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
	"github.com/pj-hoakari/tolo-operation/internal/repository"
	"github.com/pj-hoakari/tolo-operation/internal/tenantctx"
)

const testReassignmentID = "8877665544332211"

var progressInput = application.ProgressReassignmentInput{
	TenantID:       testTenantPublicID,
	EventID:        testEventPublicID,
	ReassignmentID: testReassignmentID,
}

type operationControlDeps struct {
	reassignments *MockReassignmentRepository
	states        *MockConnectionStateRepository
	outbox        *MockOutboxRepository
	transactions  *fakeTransactor
}

func newOperationControl(t *testing.T) (*application.OperationControlService, operationControlDeps) {
	t.Helper()

	controller := gomock.NewController(t)
	deps := operationControlDeps{
		reassignments: NewMockReassignmentRepository(controller),
		states:        NewMockConnectionStateRepository(controller),
		outbox:        NewMockOutboxRepository(controller),
		transactions:  &fakeTransactor{},
	}

	return application.NewOperationControlService(deps.reassignments, deps.states, deps.outbox, deps.transactions, clock), deps
}

func expectEventStates(deps operationControlDeps, states ...domain.ConnectionState) {
	deps.states.EXPECT().ListByEvent(gomock.Any(), testTenantPublicID, testEventPublicID).Return(states, nil)
}

func captureEnqueued(t *testing.T, deps operationControlDeps) *[]domain.OutboxMessage {
	t.Helper()

	var enqueued []domain.OutboxMessage

	deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.OutboxMessage) error {
		if !deps.transactions.active {
			t.Error("Enqueue ran outside the transaction")
		}

		enqueued = append(enqueued, message)

		return nil
	})

	return &enqueued
}

func assertReassignmentDelivery(t *testing.T, enqueued []domain.OutboxMessage, recipients []string, want *operationv1.Reassignment) {
	t.Helper()

	if len(enqueued) != 1 {
		t.Fatalf("enqueued %d messages, want one delivery order", len(enqueued))
	}

	if enqueued[0].Topic != domain.TopicRealtimeDelivery || enqueued[0].OrderingKey != testEventPublicID {
		t.Errorf("enqueued topic %q key %q, want realtime-delivery keyed by the event", enqueued[0].Topic, enqueued[0].OrderingKey)
	}

	got := decodeProto(t, enqueued[0].Payload, &operationv1.DeliveryOrder{})

	if id, err := uuid.Parse(got.GetDeliveryId()); err != nil || id.Version() != 7 {
		t.Errorf("delivery ID %q, want a UUIDv7", got.GetDeliveryId())
	}

	wantOrder := &operationv1.DeliveryOrder{
		DeliveryId:       got.GetDeliveryId(),
		EventId:          testEventPublicID,
		RecipientUserIds: recipients,
		Payload:          &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_Reassignment{Reassignment: want}},
	}
	if !proto.Equal(got, wantOrder) {
		t.Errorf("delivery order = %v, want %v", got, wantOrder)
	}
}

func storedReassignment(t *testing.T, eventID string, status domain.ReassignmentStatus) domain.Reassignment {
	t.Helper()

	target, err := domain.NewReassignmentTarget(domain.TargetGatePoint, "gate-1", nil)
	if err != nil {
		t.Fatalf("NewReassignmentTarget: %v", err)
	}

	return domain.Reassignment{
		ID:             testReassignmentID,
		TenantPublicID: testTenantPublicID,
		EventID:        eventID,
		StaffUserID:    testSubject,
		Target:         target,
		Status:         status,
		DirectedAt:     testNow,
	}
}

func TestDirectReassignment(t *testing.T) {
	t.Parallel()

	service, deps := newOperationControl(t)
	deps.reassignments.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, domain.Reassignment) error {
		if !deps.transactions.active {
			t.Error("Create ran outside the transaction")
		}

		return nil
	})
	expectEventStates(deps, state("staff-a", "phone", true), state("staff-b", "phone", false), state("staff-2", "phone", true))
	enqueued := captureEnqueued(t, deps)

	position := 0.4

	reassignment, err := service.DirectReassignment(withEventToken(testEventPublicID), application.DirectReassignmentInput{
		TenantID:      testTenantPublicID,
		EventID:       testEventPublicID,
		StaffUserID:   "staff-2",
		TargetKind:    domain.TargetGraphRoute,
		TargetID:      "route-1",
		RoutePosition: &position,
	})
	if err != nil {
		t.Fatalf("DirectReassignment: %v", err)
	}

	gotPosition, ok := reassignment.Target.RoutePosition()
	if reassignment.Status != domain.ReassignmentDirected || reassignment.TenantPublicID != testTenantPublicID ||
		reassignment.Target.Kind() != domain.TargetGraphRoute || reassignment.Target.ID() != "route-1" ||
		!ok || gotPosition != position || !reassignment.DirectedAt.Equal(testNow) {
		t.Errorf("DirectReassignment = %+v", reassignment)
	}

	assertReassignmentDelivery(t, *enqueued, []string{"staff-2", "staff-a"}, &operationv1.Reassignment{
		ReassignmentId: string(reassignment.ID),
		EventId:        testEventPublicID,
		StaffUserId:    "staff-2",
		Target: &operationv1.Reassignment_Anchor{Anchor: &kernelv1.GraphAnchor{
			Target:        &kernelv1.GraphAnchor_RouteId{RouteId: "route-1"},
			RoutePosition: &position,
		}},
		Status: operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_DIRECTED,
	})
}

func TestReassignmentsAreNotDeliveredWithoutConnectedStaff(t *testing.T) {
	t.Parallel()

	tests := map[string][]domain.ConnectionState{
		"no connection states":   nil,
		"all staff disconnected": {state("staff-a", "phone", false), state("staff-2", "phone", false)},
	}

	for name, states := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			direct, deps := newOperationControl(t)
			deps.reassignments.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
			expectEventStates(deps, states...)

			if _, err := direct.DirectReassignment(withEventToken(testEventPublicID), application.DirectReassignmentInput{
				TenantID: testTenantPublicID, EventID: testEventPublicID, StaffUserID: "staff-2", TargetKind: domain.TargetGatePoint, TargetID: "gate-1",
			}); err != nil {
				t.Fatalf("DirectReassignment: %v", err)
			}

			arrive, deps := newOperationControl(t)
			deps.reassignments.EXPECT().FindByID(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(storedReassignment(t, testEventPublicID, domain.ReassignmentDirected), nil)
			deps.reassignments.EXPECT().SaveStatus(gomock.Any(), gomock.Any()).Return(nil)
			expectEventStates(deps, states...)

			if _, err := arrive.ArriveReassignment(withEventToken(testEventPublicID), progressInput); err != nil {
				t.Fatalf("ArriveReassignment: %v", err)
			}
		})
	}
}

func TestDirectReassignmentRequiresATarget(t *testing.T) {
	t.Parallel()

	service, _ := newOperationControl(t)

	_, err := service.DirectReassignment(withEventToken(testEventPublicID), application.DirectReassignmentInput{
		TenantID:    testTenantPublicID,
		EventID:     testEventPublicID,
		StaffUserID: "staff-2",
	})
	if !errors.Is(err, domain.ErrTargetRequired) {
		t.Errorf("DirectReassignment error = %v, want %v", err, domain.ErrTargetRequired)
	}
}

type progressCall func(*application.OperationControlService, context.Context, application.ProgressReassignmentInput) (domain.Reassignment, error)

var progressCalls = map[string]progressCall{
	"acknowledge": (*application.OperationControlService).AcknowledgeReassignment,
	"arrive":      (*application.OperationControlService).ArriveReassignment,
}

func TestProgressingAReassignmentSavesAndDeliversTheNewStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call      string
		from      domain.ReassignmentStatus
		want      domain.ReassignmentStatus
		wantProto operationv1.ReassignmentStatus
	}{
		{"acknowledge", domain.ReassignmentDirected, domain.ReassignmentAcknowledged, operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_ACKNOWLEDGED},
		{"arrive", domain.ReassignmentDirected, domain.ReassignmentArrived, operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_ARRIVED},
		{"arrive", domain.ReassignmentAcknowledged, domain.ReassignmentArrived, operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_ARRIVED},
	}

	for _, tt := range tests {
		service, deps := newOperationControl(t)
		deps.reassignments.EXPECT().FindByID(gomock.Any(), testTenantPublicID, domain.ReassignmentID(testReassignmentID)).
			DoAndReturn(func(context.Context, string, domain.ReassignmentID) (domain.Reassignment, error) {
				if !deps.transactions.active {
					t.Errorf("%s from %s: FindByID ran outside the transaction", tt.call, tt.from)
				}

				return storedReassignment(t, testEventPublicID, tt.from), nil
			})
		deps.reassignments.EXPECT().SaveStatus(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, saved domain.Reassignment) error {
			if saved.Status != tt.want || !deps.transactions.active {
				t.Errorf("%s from %s: saved %v in transaction %v, want %v in the transaction", tt.call, tt.from, saved.Status, deps.transactions.active, tt.want)
			}

			return nil
		})
		expectEventStates(deps, state("staff-a", "phone", true), state(testSubject, "tablet", false))
		enqueued := captureEnqueued(t, deps)

		got, err := progressCalls[tt.call](service, withEventToken(testEventPublicID), progressInput)
		if err != nil || got.Status != tt.want {
			t.Fatalf("%s from %s = %v, %v, want %v", tt.call, tt.from, got.Status, err, tt.want)
		}

		assertReassignmentDelivery(t, *enqueued, []string{"staff-a"}, &operationv1.Reassignment{
			ReassignmentId: testReassignmentID,
			EventId:        testEventPublicID,
			StaffUserId:    testSubject,
			Target:         &operationv1.Reassignment_GatePointId{GatePointId: "gate-1"},
			Status:         tt.wantProto,
		})
	}
}

func TestRepeatingAReassignmentStatusChangesNothing(t *testing.T) {
	t.Parallel()

	tests := map[string]domain.ReassignmentStatus{
		"acknowledge": domain.ReassignmentAcknowledged,
		"arrive":      domain.ReassignmentArrived,
	}

	for call, status := range tests {
		service, deps := newOperationControl(t)
		stored := storedReassignment(t, testEventPublicID, status)
		deps.reassignments.EXPECT().FindByID(gomock.Any(), gomock.Any(), gomock.Any()).Return(stored, nil)

		got, err := progressCalls[call](service, withEventToken(testEventPublicID), progressInput)
		if err != nil || got != stored {
			t.Errorf("%s on %s = %+v, %v, want the stored reassignment unchanged", call, status, got, err)
		}
	}
}

func TestAcknowledgingAnArrivedReassignmentFails(t *testing.T) {
	t.Parallel()

	service, deps := newOperationControl(t)
	deps.reassignments.EXPECT().FindByID(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(storedReassignment(t, testEventPublicID, domain.ReassignmentArrived), nil)

	_, err := service.AcknowledgeReassignment(withEventToken(testEventPublicID), progressInput)
	if !errors.Is(err, domain.ErrReassignmentRegress) {
		t.Errorf("AcknowledgeReassignment error = %v, want %v", err, domain.ErrReassignmentRegress)
	}
}

func TestOnlyTheReassignedStaffProgressesAReassignment(t *testing.T) {
	t.Parallel()

	for call, progress := range progressCalls {
		service, deps := newOperationControl(t)
		stored := storedReassignment(t, testEventPublicID, domain.ReassignmentDirected)
		stored.StaffUserID = "staff-2"
		deps.reassignments.EXPECT().FindByID(gomock.Any(), gomock.Any(), gomock.Any()).Return(stored, nil)

		_, err := progress(service, withEventToken(testEventPublicID), progressInput)
		if !errors.Is(err, domain.ErrNotReassignedStaff) {
			t.Errorf("%s error = %v, want %v", call, err, domain.ErrNotReassignedStaff)
		}
	}
}

func TestProgressDoesNotFindAnotherEventsReassignment(t *testing.T) {
	t.Parallel()

	for call, progress := range progressCalls {
		service, deps := newOperationControl(t)
		deps.reassignments.EXPECT().FindByID(gomock.Any(), testTenantPublicID, domain.ReassignmentID(testReassignmentID)).
			Return(storedReassignment(t, otherEventPublicID, domain.ReassignmentDirected), nil)

		_, err := progress(service, withEventToken(testEventPublicID), progressInput)
		if !errors.Is(err, repository.ErrReassignmentNotFound) {
			t.Errorf("%s error = %v, want %v", call, err, repository.ErrReassignmentNotFound)
		}
	}
}

func TestProgressReportsAnUnknownReassignment(t *testing.T) {
	t.Parallel()

	for call, progress := range progressCalls {
		service, deps := newOperationControl(t)
		deps.reassignments.EXPECT().FindByID(gomock.Any(), gomock.Any(), gomock.Any()).Return(domain.Reassignment{}, repository.ErrReassignmentNotFound)

		_, err := progress(service, withEventToken(testEventPublicID), progressInput)
		if !errors.Is(err, repository.ErrReassignmentNotFound) {
			t.Errorf("%s error = %v, want %v", call, err, repository.ErrReassignmentNotFound)
		}
	}
}

func TestListReassignments(t *testing.T) {
	t.Parallel()

	service, deps := newOperationControl(t)
	current := []domain.Reassignment{storedReassignment(t, testEventPublicID, domain.ReassignmentArrived)}
	deps.reassignments.EXPECT().ListCurrent(gomock.Any(), testTenantPublicID, testEventPublicID).Return(current, nil)

	got, err := service.ListReassignments(withEventToken(testEventPublicID), application.ListReassignmentsInput{
		TenantID: testTenantPublicID,
		EventID:  testEventPublicID,
	})
	if err != nil {
		t.Fatalf("ListReassignments: %v", err)
	}

	if len(got) != 1 || got[0] != current[0] {
		t.Errorf("ListReassignments = %+v, want %+v", got, current)
	}
}

func TestOperationControlChecksTheRequestScope(t *testing.T) {
	t.Parallel()

	calls := map[string]func(*application.OperationControlService, context.Context, string, string) error{
		"direct": func(service *application.OperationControlService, ctx context.Context, tenantID, eventID string) error {
			_, err := service.DirectReassignment(ctx, application.DirectReassignmentInput{
				TenantID: tenantID, EventID: eventID, StaffUserID: "staff-2", TargetKind: domain.TargetGatePoint, TargetID: "gate-1",
			})

			return err
		},
		"acknowledge": func(service *application.OperationControlService, ctx context.Context, tenantID, eventID string) error {
			_, err := service.AcknowledgeReassignment(ctx, application.ProgressReassignmentInput{
				TenantID: tenantID, EventID: eventID, ReassignmentID: testReassignmentID,
			})

			return err
		},
		"arrive": func(service *application.OperationControlService, ctx context.Context, tenantID, eventID string) error {
			_, err := service.ArriveReassignment(ctx, application.ProgressReassignmentInput{
				TenantID: tenantID, EventID: eventID, ReassignmentID: testReassignmentID,
			})

			return err
		},
		"list": func(service *application.OperationControlService, ctx context.Context, tenantID, eventID string) error {
			_, err := service.ListReassignments(ctx, application.ListReassignmentsInput{TenantID: tenantID, EventID: eventID})

			return err
		},
	}

	tests := []struct {
		name     string
		tenantID string
		eventID  string
		want     error
	}{
		{"missing tenant", " ", testEventPublicID, domain.ErrTenantRequired},
		{"missing event", testTenantPublicID, " ", domain.ErrEventRequired},
		{"tenant other than the token's", otherTenantPublicID, testEventPublicID, tenantctx.ErrMismatch},
		{"event other than the token's", testTenantPublicID, otherEventPublicID, tenantctx.ErrEventMismatch},
	}

	for name, call := range calls {
		for _, tt := range tests {
			service, _ := newOperationControl(t)

			if err := call(service, withEventToken(testEventPublicID), tt.tenantID, tt.eventID); !errors.Is(err, tt.want) {
				t.Errorf("%s with %s: error = %v, want %v", name, tt.name, err, tt.want)
			}
		}
	}
}
