package application_test

import (
	"context"
	"slices"
	"testing"

	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/application"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
)

func decodeProto[M proto.Message](t *testing.T, raw []byte, message M) M {
	t.Helper()

	if err := proto.Unmarshal(raw, message); err != nil {
		t.Fatalf("decode %x: %v", raw, err)
	}

	return message
}

func connectionStates(connected map[string]bool) []domain.ConnectionState {
	states := make([]domain.ConnectionState, 0, len(connected))
	for userID, isConnected := range connected {
		states = append(states, domain.ConnectionState{
			TenantPublicID: testTenantPublicID,
			EventID:        testEventPublicID,
			UserID:         userID,
			DeviceID:       "device-" + userID,
			Connected:      isConnected,
			At:             testNow,
		})
	}

	return states
}

func TestCreatingAStaffMessagePublishesItToItsAudiences(t *testing.T) {
	t.Parallel()

	someoneConnected := map[string]bool{testSubject: true, "staff-a": true, "staff-b": false}
	nobodyConnected := map[string]bool{"staff-b": false}

	tests := []struct {
		name          string
		kind          domain.MessageKind
		audience      domain.Audience
		connected     map[string]bool
		wantTopics    []domain.Topic
		wantAudience  operationv1.Audience
		wantRecipient []string
		wantKind      operationv1.StaffMessageKind
		wantPriority  operationv1.ReportPriority
	}{
		{"a staff message", domain.MessageKindStaffMessage, domain.AudienceStaff, someoneConnected,
			[]domain.Topic{domain.TopicRealtimeDelivery}, operationv1.Audience_AUDIENCE_STAFF, []string{"staff-a", testSubject},
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_NORMAL, operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED},
		{"a message for both", domain.MessageKindStaffMessage, domain.AudienceBoth, someoneConnected,
			[]domain.Topic{domain.TopicGuestMessages, domain.TopicRealtimeDelivery}, operationv1.Audience_AUDIENCE_BOTH, []string{"staff-a", testSubject},
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_NORMAL, operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED},
		{"a guest message", domain.MessageKindStaffMessage, domain.AudienceGuest, someoneConnected,
			[]domain.Topic{domain.TopicGuestMessages}, operationv1.Audience_AUDIENCE_GUEST, nil,
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_NORMAL, operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED},
		{"a staff message with no staff connected", domain.MessageKindStaffMessage, domain.AudienceStaff, nobodyConnected,
			nil, operationv1.Audience_AUDIENCE_STAFF, nil,
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_NORMAL, operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED},
		{"guidance info", domain.MessageKindGuidanceInfo, domain.AudienceStaff, someoneConnected,
			[]domain.Topic{domain.TopicRealtimeDelivery}, operationv1.Audience_AUDIENCE_STAFF, []string{"staff-a", testSubject},
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_GUIDANCE_INFO, operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED},
		{"a report", domain.MessageKindReport, domain.AudienceStaff, someoneConnected,
			[]domain.Topic{domain.TopicRealtimeDelivery}, operationv1.Audience_AUDIENCE_STAFF, []string{"staff-a", testSubject},
			operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_REPORT, operationv1.ReportPriority_REPORT_PRIORITY_HIGH},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, deps := newStaffCommunicationWithOutbox(t)

			var stored domain.StaffMessage

			deps.messages.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.StaffMessage) error {
				if !deps.transactions.active {
					t.Error("Create ran outside the transaction")
				}

				stored = message

				return nil
			})
			deps.states.EXPECT().ListByEvent(gomock.Any(), testTenantPublicID, testEventPublicID).
				Return(connectionStates(tt.connected), nil).AnyTimes()

			var enqueued []domain.OutboxMessage

			deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.OutboxMessage) error {
				if !deps.transactions.active {
					t.Error("Enqueue ran outside the transaction that created the message")
				}

				enqueued = append(enqueued, message)

				return nil
			}).Times(len(tt.wantTopics))

			ctx := withEventToken(testEventPublicID)

			var err error

			switch tt.kind {
			case domain.MessageKindGuidanceInfo:
				_, err = service.ShareGuidanceInfo(ctx, application.ShareGuidanceInfoInput{
					TenantID: testTenantPublicID,
					EventID:  testEventPublicID,
					Body:     " gate B is open ",
				})
			case domain.MessageKindReport:
				_, err = service.SendStaffReport(ctx, application.SendStaffReportInput{
					TenantID: testTenantPublicID,
					EventID:  testEventPublicID,
					Body:     " gate B is open ",
					Priority: domain.ReportPriorityHigh,
				})
			case domain.MessageKindStaffMessage:
				_, err = service.SendStaffMessage(ctx, application.SendStaffMessageInput{
					TenantID: testTenantPublicID,
					EventID:  testEventPublicID,
					Audience: tt.audience,
					Body:     " gate B is open ",
				})
			}

			if err != nil {
				t.Fatalf("creating the message: %v", err)
			}

			topics := make([]domain.Topic, 0, len(enqueued))
			for _, message := range enqueued {
				topics = append(topics, message.Topic)

				if message.OrderingKey != testEventPublicID {
					t.Errorf("%s ordering key = %q, want the event", message.Topic, message.OrderingKey)
				}
			}

			if !slices.Equal(topics, tt.wantTopics) {
				t.Fatalf("enqueued topics %v, want %v", topics, tt.wantTopics)
			}

			for _, message := range enqueued {
				switch message.Topic {
				case domain.TopicGuestMessages:
					want := &operationv1.GuestMessagesUpdate{
						EventId: testEventPublicID,
						Upserts: []*operationv1.GuestMessage{{
							MessageId: string(stored.ID),
							Body:      "gate B is open",
							SentAt:    timestamppb.New(testNow),
						}},
					}
					if got := decodeProto(t, message.Payload, &operationv1.GuestMessagesUpdate{}); !proto.Equal(got, want) {
						t.Errorf("guest-messages payload = %v, want %v", got, want)
					}
				case domain.TopicRealtimeDelivery:
					got := decodeProto(t, message.Payload, &operationv1.DeliveryOrder{})
					if got.GetDeliveryId() == "" {
						t.Error("delivery order has no delivery ID")
					}

					want := &operationv1.DeliveryOrder{
						DeliveryId:       got.GetDeliveryId(),
						EventId:          testEventPublicID,
						RecipientUserIds: tt.wantRecipient,
						Payload: &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_StaffMessage{StaffMessage: &operationv1.StaffMessage{
							MessageId:    string(stored.ID),
							EventId:      testEventPublicID,
							SenderUserId: testSubject,
							Audience:     tt.wantAudience,
							Body:         "gate B is open",
							SentAt:       timestamppb.New(testNow),
							Kind:         tt.wantKind,
							Priority:     tt.wantPriority,
						}}},
					}
					if !proto.Equal(got, want) {
						t.Errorf("realtime-delivery payload = %v, want %v", got, want)
					}
				}
			}
		})
	}
}

func TestRevokeStaffMessagePublishesTheRevocationOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		audience  domain.Audience
		revoked   bool
		publishes bool
	}{
		{"a guest message", domain.AudienceGuest, true, true},
		{"a message for both", domain.AudienceBoth, true, true},
		{"an already revoked guest message", domain.AudienceGuest, false, false},
		{"a staff message", domain.AudienceStaff, true, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, deps := newStaffCommunicationWithOutbox(t)
			deps.messages.EXPECT().Revoke(gomock.Any(), testTenantPublicID, testEventPublicID, domain.MessageID(testMessageID), testNow).
				Return(tt.audience, tt.revoked, nil)

			if tt.publishes {
				deps.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, message domain.OutboxMessage) error {
					if !deps.transactions.active {
						t.Error("Enqueue ran outside the transaction that revoked the message")
					}

					want := &operationv1.GuestMessagesUpdate{EventId: testEventPublicID, RevokedMessageIds: []string{testMessageID}}

					got := decodeProto(t, message.Payload, &operationv1.GuestMessagesUpdate{})
					if message.Topic != domain.TopicGuestMessages || message.OrderingKey != testEventPublicID || !proto.Equal(got, want) {
						t.Errorf("enqueued %s %s %v, want guest-messages %v", message.Topic, message.OrderingKey, got, want)
					}

					return nil
				})
			}

			err := service.RevokeStaffMessage(withEventToken(testEventPublicID), application.RevokeStaffMessageInput{
				TenantID:  testTenantPublicID,
				EventID:   testEventPublicID,
				MessageID: testMessageID,
			})
			if err != nil {
				t.Fatalf("RevokeStaffMessage: %v", err)
			}
		})
	}
}
