package domain

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	kernelv1 "github.com/pj-hoakari/tolo-kernel-proto/gen/tolo/kernel/v1"
	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
)

type Topic string

const (
	TopicGuestMessages    Topic = "guest-messages"
	TopicRealtimeDelivery Topic = "realtime-delivery"
)

type OutboxMessage struct {
	Topic        Topic
	OrderingKey  string
	Payload      []byte
	TraceContext map[string]string
}

func NewOutboxMessage(topic Topic, orderingKey string, payload proto.Message) (OutboxMessage, error) {
	encoded, err := proto.Marshal(payload)
	if err != nil {
		return OutboxMessage{}, fmt.Errorf("encode %s payload: %w", topic, err)
	}

	return OutboxMessage{Topic: topic, OrderingKey: orderingKey, Payload: encoded, TraceContext: nil}, nil
}

type OutboxStatus string

const (
	OutboxPending   OutboxStatus = "pending"
	OutboxSent      OutboxStatus = "sent"
	OutboxAbandoned OutboxStatus = "abandoned"
)

type OutboxEntry struct {
	ID       int64
	Message  OutboxMessage
	Status   OutboxStatus
	Attempts int
}

func (e OutboxEntry) Published() OutboxEntry {
	e.Attempts++
	e.Status = OutboxSent

	return e
}

func (e OutboxEntry) PublishFailed(maxAttempts int) OutboxEntry {
	e.Attempts++
	if e.Attempts >= maxAttempts {
		e.Status = OutboxAbandoned
	}

	return e
}

func (a Audience) IncludesGuests() bool {
	return a == AudienceGuest || a == AudienceBoth
}

func (a Audience) IncludesStaff() bool {
	return slices.Contains(AudiencesVisibleTo(AudienceStaff), a)
}

var protoAudiences = map[operationv1.Audience]Audience{
	operationv1.Audience_AUDIENCE_STAFF: AudienceStaff,
	operationv1.Audience_AUDIENCE_GUEST: AudienceGuest,
	operationv1.Audience_AUDIENCE_BOTH:  AudienceBoth,
}

var protoMessageKinds = map[MessageKind]operationv1.StaffMessageKind{
	MessageKindStaffMessage: operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_NORMAL,
	MessageKindGuidanceInfo: operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_GUIDANCE_INFO,
	MessageKindReport:       operationv1.StaffMessageKind_STAFF_MESSAGE_KIND_REPORT,
}

var protoReportPriorities = map[operationv1.ReportPriority]ReportPriority{
	operationv1.ReportPriority_REPORT_PRIORITY_LOW:      ReportPriorityLow,
	operationv1.ReportPriority_REPORT_PRIORITY_MEDIUM:   ReportPriorityMedium,
	operationv1.ReportPriority_REPORT_PRIORITY_HIGH:     ReportPriorityHigh,
	operationv1.ReportPriority_REPORT_PRIORITY_CRITICAL: ReportPriorityCritical,
}

func ReportPriorityFromProto(priority operationv1.ReportPriority) ReportPriority {
	return protoReportPriorities[priority]
}

func (p ReportPriority) Proto() operationv1.ReportPriority {
	for protoValue, domainValue := range protoReportPriorities {
		if domainValue == p {
			return protoValue
		}
	}

	return operationv1.ReportPriority_REPORT_PRIORITY_UNSPECIFIED
}

func AudienceFromProto(audience operationv1.Audience) Audience {
	return protoAudiences[audience]
}

func (a Audience) Proto() operationv1.Audience {
	for protoValue, domainValue := range protoAudiences {
		if domainValue == a {
			return protoValue
		}
	}

	return operationv1.Audience_AUDIENCE_UNSPECIFIED
}

func (m StaffMessage) Proto() *operationv1.StaffMessage {
	return &operationv1.StaffMessage{
		MessageId:    string(m.ID),
		EventId:      m.EventID,
		SenderUserId: m.SenderUserID,
		Audience:     m.Audience.Proto(),
		Body:         m.Body,
		SentAt:       timestamppb.New(m.SentAt),
		Kind:         protoMessageKinds[m.Kind],
		Priority:     m.Priority.Proto(),
	}
}

func StaffDelivery(message StaffMessage) *operationv1.DeliveryPayload {
	if !message.Audience.IncludesStaff() {
		return nil
	}

	return &operationv1.DeliveryPayload{Kind: &operationv1.DeliveryPayload_StaffMessage{StaffMessage: message.Proto()}}
}

func GuestUpsert(message StaffMessage) *operationv1.GuestMessagesUpdate {
	if !message.Audience.IncludesGuests() {
		return nil
	}

	return &operationv1.GuestMessagesUpdate{
		EventId: message.EventID,
		Upserts: []*operationv1.GuestMessage{{
			MessageId: string(message.ID),
			Body:      message.Body,
			SentAt:    timestamppb.New(message.SentAt.UTC()),
		}},
		RevokedMessageIds: nil,
	}
}

func GuestRevocation(eventID string, id MessageID, audience Audience) *operationv1.GuestMessagesUpdate {
	if !audience.IncludesGuests() {
		return nil
	}

	return &operationv1.GuestMessagesUpdate{EventId: eventID, Upserts: nil, RevokedMessageIds: []string{string(id)}}
}

var protoReassignmentStatuses = map[ReassignmentStatus]operationv1.ReassignmentStatus{
	ReassignmentDirected:     operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_DIRECTED,
	ReassignmentAcknowledged: operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_ACKNOWLEDGED,
	ReassignmentArrived:      operationv1.ReassignmentStatus_REASSIGNMENT_STATUS_ARRIVED,
}

func NewProtoReassignment(reassignment Reassignment) *operationv1.Reassignment {
	res := &operationv1.Reassignment{
		ReassignmentId: string(reassignment.ID),
		EventId:        reassignment.EventID,
		StaffUserId:    reassignment.StaffUserID,
		Target:         nil,
		Status:         protoReassignmentStatuses[reassignment.Status],
	}

	target := reassignment.Target
	anchor := &kernelv1.GraphAnchor{Target: nil, RoutePosition: nil}

	if position, ok := target.RoutePosition(); ok {
		anchor.RoutePosition = &position
	}

	switch target.Kind() {
	case TargetObservationPoint:
		res.Target = &operationv1.Reassignment_ObservationPointId{ObservationPointId: target.ID()}
	case TargetGatePoint:
		res.Target = &operationv1.Reassignment_GatePointId{GatePointId: target.ID()}
	case TargetGraphPoint:
		anchor.Target = &kernelv1.GraphAnchor_PointId{PointId: target.ID()}
		res.Target = &operationv1.Reassignment_Anchor{Anchor: anchor}
	case TargetGraphRoute:
		anchor.Target = &kernelv1.GraphAnchor_RouteId{RouteId: target.ID()}
		res.Target = &operationv1.Reassignment_Anchor{Anchor: anchor}
	}

	return res
}
