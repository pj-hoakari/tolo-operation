package application_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/application"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
)

var errNotificationDown = errors.New("notification unavailable")

type fakeNotifier struct {
	requests []application.PushRequest
	results  []application.PushResult
	err      error
}

func (f *fakeNotifier) SendPush(_ context.Context, request application.PushRequest) ([]application.PushResult, error) {
	f.requests = append(f.requests, request)
	if f.err != nil {
		return nil, f.err
	}

	if f.results != nil {
		return f.results, nil
	}

	results := make([]application.PushResult, 0, len(request.RecipientUserIDs))
	for _, userID := range request.RecipientUserIDs {
		results = append(results, application.PushResult{UserID: userID, Sent: true})
	}

	return results, nil
}

type proposalDeliveryDeps struct {
	states   *MockConnectionStateRepository
	outbox   *MockOutboxRepository
	notifier *fakeNotifier
}

func newProposalDelivery(t *testing.T) (*application.DeliveryCoordinationService, proposalDeliveryDeps) {
	t.Helper()

	controller := gomock.NewController(t)
	deps := proposalDeliveryDeps{
		states:   NewMockConnectionStateRepository(controller),
		outbox:   NewMockOutboxRepository(controller),
		notifier: &fakeNotifier{},
	}

	return application.NewDeliveryCoordinationService(deps.states, NewMockFeedbackRepository(controller), deps.outbox, deps.notifier), deps
}

func state(userID, deviceID string, connected bool) domain.ConnectionState {
	return domain.ConnectionState{
		TenantPublicID: testTenantPublicID,
		EventID:        testEventPublicID,
		UserID:         userID,
		DeviceID:       deviceID,
		Connected:      connected,
		At:             testNow,
	}
}

func flowProposal() *operationv1.DeliveryPayload {
	return &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_FlowProposals{FlowProposals: &operationv1.FlowProposals{
		DetourProposals: []*operationv1.DetourProposal{{OriginRouteId: "route-a", RouteIds: []string{"route-b"}}},
	}}}
}

func flowProposalInput() application.RequestProposalDeliveryInput {
	return application.RequestProposalDeliveryInput{
		TenantID: testTenantPublicID,
		EventID:  testEventPublicID,
		Proposal: flowProposal(),
	}
}

func TestRequestProposalDeliveryRoutesRecipientsByConnectionState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		states       []domain.ConnectionState
		wantRealtime []string
		wantPush     []string
	}{
		{
			name:         "all connected",
			states:       []domain.ConnectionState{state("staff-a", "phone", true), state("staff-b", "phone", true)},
			wantRealtime: []string{"staff-a", "staff-b"},
			wantPush:     nil,
		},
		{
			name:         "all disconnected",
			states:       []domain.ConnectionState{state("staff-a", "phone", false), state("staff-b", "phone", false)},
			wantRealtime: nil,
			wantPush:     []string{"staff-a", "staff-b"},
		},
		{
			name: "mixed, with one staff member open on any of two devices",
			states: []domain.ConnectionState{
				state("staff-a", "phone", false), state("staff-a", "tablet", true),
				state("staff-b", "phone", false),
				state("staff-c", "phone", true),
			},
			wantRealtime: []string{"staff-a", "staff-c"},
			wantPush:     []string{"staff-b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, deps := newProposalDelivery(t)
			deps.states.EXPECT().ListByEvent(gomock.Any(), testTenantPublicID, testEventPublicID).Return(tt.states, nil)

			var enqueued []domain.OutboxMessage

			if tt.wantRealtime != nil {
				deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.OutboxMessage) error {
					enqueued = append(enqueued, message)

					return nil
				})
			}

			result, err := service.RequestProposalDelivery(withServiceToken(), flowProposalInput())
			if err != nil {
				t.Fatalf("RequestProposalDelivery: %v", err)
			}

			id, err := uuid.Parse(string(result.DeliveryID))
			if err != nil || id.Version() != 7 {
				t.Errorf("delivery ID %q, want a UUIDv7", result.DeliveryID)
			}

			if result.RealtimeCount != len(tt.wantRealtime) || result.NotificationCount != len(tt.wantPush) {
				t.Errorf("counts = realtime %d, notification %d, want %d and %d",
					result.RealtimeCount, result.NotificationCount, len(tt.wantRealtime), len(tt.wantPush))
			}

			if tt.wantRealtime != nil {
				assertDeliveryOrder(t, enqueued, result.DeliveryID, tt.wantRealtime)
			}

			if tt.wantPush == nil {
				if len(deps.notifier.requests) != 0 {
					t.Errorf("SendPush called %d times, want none", len(deps.notifier.requests))
				}

				return
			}

			if len(deps.notifier.requests) != 1 {
				t.Fatalf("SendPush called %d times, want once", len(deps.notifier.requests))
			}

			request := deps.notifier.requests[0]
			if !reflect.DeepEqual(request.RecipientUserIDs, tt.wantPush) ||
				request.TenantPublicID != testTenantPublicID || request.EventID != testEventPublicID ||
				request.Message.Data["delivery_id"] != string(result.DeliveryID) || request.Message.Data["kind"] != "flow_proposals" {
				t.Errorf("SendPush request = %+v, want %v for delivery %s", request, tt.wantPush, result.DeliveryID)
			}
		})
	}
}

func assertDeliveryOrder(t *testing.T, enqueued []domain.OutboxMessage, deliveryID domain.DeliveryID, recipients []string) {
	t.Helper()

	if len(enqueued) != 1 {
		t.Fatalf("enqueued %d messages, want one delivery order", len(enqueued))
	}

	if enqueued[0].Topic != domain.TopicRealtimeDelivery || enqueued[0].OrderingKey != testEventPublicID {
		t.Errorf("enqueued topic %q key %q, want realtime-delivery keyed by the event", enqueued[0].Topic, enqueued[0].OrderingKey)
	}

	want := &operationv1.DeliveryOrder{
		DeliveryId:       string(deliveryID),
		EventId:          testEventPublicID,
		RecipientUserIds: recipients,
		Payload:          flowProposal(),
	}
	if got := decodeProto(t, enqueued[0].Payload, &operationv1.DeliveryOrder{}); !proto.Equal(got, want) {
		t.Errorf("delivery order = %v, want %v", got, want)
	}
}

func TestRequestProposalDeliveryCountsOnlyPushesThatWereSent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		results          []application.PushResult
		err              error
		wantNotification int
	}{
		{"one recipient fails", []application.PushResult{
			{UserID: "staff-a", DeviceID: "phone", Sent: true},
			{UserID: "staff-b", DeviceID: "phone", FailureReason: "unavailable"},
		}, nil, 1},
		{"one recipient has no device token", []application.PushResult{
			{UserID: "staff-a", DeviceID: "phone", Sent: true},
			{UserID: "staff-b", FailureReason: application.PushReasonNoDeviceToken},
		}, nil, 1},
		{"a recipient reached on two devices counts once", []application.PushResult{
			{UserID: "staff-a", DeviceID: "phone", Sent: true},
			{UserID: "staff-a", DeviceID: "tablet", Sent: true},
		}, nil, 1},
		{"a recipient reached on any device counts", []application.PushResult{
			{UserID: "staff-a", DeviceID: "phone", FailureReason: "unavailable"},
			{UserID: "staff-a", DeviceID: "tablet", Sent: true},
			{UserID: "staff-b", DeviceID: "phone", Sent: true},
			{UserID: "staff-b", DeviceID: "tablet", FailureReason: "unavailable"},
		}, nil, 2},
		{"the whole call fails", nil, errNotificationDown, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, deps := newProposalDelivery(t)
			deps.notifier.results, deps.notifier.err = tt.results, tt.err
			deps.states.EXPECT().ListByEvent(gomock.Any(), gomock.Any(), gomock.Any()).Return([]domain.ConnectionState{
				state("staff-a", "phone", false), state("staff-b", "phone", false), state("staff-c", "phone", true),
			}, nil)
			deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).Return(nil)

			result, err := service.RequestProposalDelivery(withServiceToken(), flowProposalInput())
			if err != nil {
				t.Fatalf("RequestProposalDelivery: %v, want the delivery to go on despite push failures", err)
			}

			if result.RealtimeCount != 1 || result.NotificationCount != tt.wantNotification {
				t.Errorf("counts = realtime %d, notification %d, want 1 and %d", result.RealtimeCount, result.NotificationCount, tt.wantNotification)
			}
		})
	}
}

func TestRequestProposalDeliveryWarnsOnlyAboutPushesThatFailed(t *testing.T) {
	var logs bytes.Buffer

	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	service, deps := newProposalDelivery(t)
	deps.notifier.results = []application.PushResult{
		{UserID: "staff-a", FailureReason: application.PushReasonNoDeviceToken},
		{UserID: "staff-b", DeviceID: "tablet", FailureReason: "unavailable"},
	}
	deps.states.EXPECT().ListByEvent(gomock.Any(), gomock.Any(), gomock.Any()).Return([]domain.ConnectionState{
		state("staff-a", "phone", false), state("staff-b", "phone", false),
	}, nil)

	if _, err := service.RequestProposalDelivery(withServiceToken(), flowProposalInput()); err != nil {
		t.Fatalf("RequestProposalDelivery: %v", err)
	}

	got := logs.String()
	if strings.Count(got, "level=WARN") != 1 || !strings.Contains(got, "user_id=staff-b device_id=tablet reason=unavailable") {
		t.Errorf("logs = %q, want one warning, about staff-b", got)
	}
}

func TestRequestProposalDeliveryToAPairWithoutStaffDeliversNowhere(t *testing.T) {
	t.Parallel()

	service, deps := newProposalDelivery(t)
	deps.states.EXPECT().ListByEvent(gomock.Any(), otherTenantPublicID, testEventPublicID).Return(nil, nil)

	input := flowProposalInput()
	input.TenantID = otherTenantPublicID

	result, err := service.RequestProposalDelivery(withServiceToken(), input)
	if err != nil {
		t.Fatalf("RequestProposalDelivery: %v", err)
	}

	if result.RealtimeCount != 0 || result.NotificationCount != 0 || len(deps.notifier.requests) != 0 {
		t.Errorf("result %+v with %d push requests, want no delivery", result, len(deps.notifier.requests))
	}
}

func TestRequestProposalDeliveryRejectsAMissingPayload(t *testing.T) {
	t.Parallel()

	service, _ := newProposalDelivery(t)
	input := flowProposalInput()
	input.Proposal = nil

	if _, err := service.RequestProposalDelivery(withServiceToken(), input); !errors.Is(err, domain.ErrProposalRequired) {
		t.Errorf("RequestProposalDelivery error = %v, want %v", err, domain.ErrProposalRequired)
	}
}

func TestRequestProposalDeliveryFailsBeforePushingWhenTheRealtimeEnqueueFails(t *testing.T) {
	t.Parallel()

	service, deps := newProposalDelivery(t)
	deps.states.EXPECT().ListByEvent(gomock.Any(), gomock.Any(), gomock.Any()).Return([]domain.ConnectionState{
		state("staff-a", "phone", true), state("staff-b", "phone", false),
	}, nil)
	deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).Return(errors.New("database down"))

	if _, err := service.RequestProposalDelivery(withServiceToken(), flowProposalInput()); err == nil {
		t.Fatal("RequestProposalDelivery succeeded, want the enqueue failure")
	}

	if len(deps.notifier.requests) != 0 {
		t.Errorf("SendPush called %d times, want none so that a retried request does not push twice", len(deps.notifier.requests))
	}
}

func TestRequestProposalDeliveryKeepsTheLimitRatioOfARestrictionAsGiven(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		ratio *float64
	}{
		{"with a ratio", proto.Float64(0.6)},
		{"with a zero ratio", proto.Float64(0)},
		{"without a ratio", nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, deps := newProposalDelivery(t)
			deps.states.EXPECT().ListByEvent(gomock.Any(), gomock.Any(), gomock.Any()).Return([]domain.ConnectionState{
				state("staff-a", "phone", true),
			}, nil)

			var enqueued domain.OutboxMessage

			deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.OutboxMessage) error {
				enqueued = message

				return nil
			})

			input := flowProposalInput()
			input.Proposal = &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_FlowProposals{FlowProposals: &operationv1.FlowProposals{
				RestrictionProposals: []*operationv1.RestrictionProposal{{
					RouteId:    "route-a",
					Action:     operationv1.RestrictionAction_RESTRICTION_ACTION_LIMIT,
					LimitValue: proto.Float64(12.5),
					LimitRatio: tt.ratio,
				}},
			}}}

			if _, err := service.RequestProposalDelivery(withServiceToken(), input); err != nil {
				t.Fatalf("RequestProposalDelivery: %v", err)
			}

			order := decodeProto(t, enqueued.Payload, &operationv1.DeliveryOrder{})
			got := order.GetPayload().GetFlowProposals().GetRestrictionProposals()[0]

			if tt.ratio == nil {
				if got.LimitRatio != nil {
					t.Errorf("delivered limit_ratio = %v, want it absent as in the request", got.GetLimitRatio())
				}

				return
			}

			if got.LimitRatio == nil || got.GetLimitRatio() != *tt.ratio {
				t.Errorf("delivered limit_ratio = %v (present %t), want %v", got.GetLimitRatio(), got.LimitRatio != nil, *tt.ratio)
			}
		})
	}
}
