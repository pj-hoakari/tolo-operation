package connect

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	notificationv1 "github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1"
	"github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1/notificationv1connect"

	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/application"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
)

type fakeNotificationService struct {
	response      *notificationv1.SendPushResponse
	stall         bool
	request       *notificationv1.SendPushRequest
	authorization string
}

func (f *fakeNotificationService) SendPush(ctx context.Context, req *notificationv1.SendPushRequest) (*notificationv1.SendPushResponse, error) {
	if f.stall {
		<-ctx.Done()

		return nil, ctx.Err()
	}

	f.request = req
	if info, ok := connectrpc.CallInfoForServerContext(ctx); ok {
		f.authorization = info.RequestHeader().Get("Authorization")
	}

	return f.response, nil
}

func newNotificationClient(t *testing.T, service *fakeNotificationService, timeout time.Duration) *NotificationClient {
	t.Helper()

	server := connectrpc.NewServer()
	notificationv1connect.RegisterNotificationServiceHandler(server, service)

	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)

	httpServer := newTestServer(t, mux)

	return NewNotificationClient(httpServer.Client(), httpServer.URL, timeout)
}

func pushRequest() application.PushRequest {
	return application.PushRequest{
		TenantPublicID:   testTenantPublicID,
		EventID:          testEventPublicID,
		RecipientUserIDs: []string{"staff-a", "staff-b"},
		Message:          domain.PushMessage{Title: "title", Body: "body", Data: map[string]string{"kind": "flow_proposals"}},
	}
}

func TestNotificationClientMapsTheRequestAndEachDeviceResult(t *testing.T) {
	t.Parallel()

	service := &fakeNotificationService{response: &notificationv1.SendPushResponse{Results: []*notificationv1.PushResult{
		{UserId: "staff-a", DeviceId: "phone", Status: notificationv1.PushStatus_PUSH_STATUS_SENT},
		{UserId: "staff-a", DeviceId: "tablet", Status: notificationv1.PushStatus_PUSH_STATUS_FAILED, FailureReason: "unavailable"},
		{UserId: "staff-b", Status: notificationv1.PushStatus_PUSH_STATUS_UNSPECIFIED},
	}}}

	results, err := newNotificationClient(t, service, time.Minute).SendPush(t.Context(), pushRequest())
	if err != nil {
		t.Fatalf("SendPush: %v", err)
	}

	wantRequest := &notificationv1.SendPushRequest{
		TenantId:         testTenantPublicID,
		EventId:          testEventPublicID,
		RecipientUserIds: []string{"staff-a", "staff-b"},
		Message:          &notificationv1.PushMessage{Title: "title", Body: "body", Data: map[string]string{"kind": "flow_proposals"}},
	}
	if !proto.Equal(service.request, wantRequest) {
		t.Errorf("request = %v, want %v", service.request, wantRequest)
	}

	wantResults := []application.PushResult{
		{UserID: "staff-a", DeviceID: "phone", Sent: true},
		{UserID: "staff-a", DeviceID: "tablet", Sent: false, FailureReason: "unavailable"},
		{UserID: "staff-b", Sent: false},
	}
	if !reflect.DeepEqual(results, wantResults) {
		t.Errorf("results = %+v, want %+v", results, wantResults)
	}
}

func TestNotificationClientGivesUpAfterTheTimeout(t *testing.T) {
	t.Parallel()

	_, err := newNotificationClient(t, &fakeNotificationService{stall: true}, 50*time.Millisecond).SendPush(t.Context(), pushRequest())
	if got := connectrpc.CodeOf(err); got != connectrpc.CodeDeadlineExceeded {
		t.Errorf("SendPush error = %v, want %v", err, connectrpc.CodeDeadlineExceeded)
	}
}

func TestNotificationClientReportsAnUnreachableService(t *testing.T) {
	t.Parallel()

	httpServer := newTestServer(t, http.NotFoundHandler())
	client := NewNotificationClient(httpServer.Client(), httpServer.URL, time.Minute)
	httpServer.Close()

	_, err := client.SendPush(t.Context(), pushRequest())
	if got := connectrpc.CodeOf(err); got != connectrpc.CodeUnavailable {
		t.Errorf("SendPush error = %v, want %v", err, connectrpc.CodeUnavailable)
	}
}

type pushingDeliveryCoordination struct {
	fakeDeliveryCoordination
	notifier application.Notifier
}

func (p *pushingDeliveryCoordination) RequestProposalDelivery(
	ctx context.Context,
	_ application.RequestProposalDeliveryInput,
) (application.DeliveryResult, error) {
	_, err := p.notifier.SendPush(ctx, pushRequest())

	return application.DeliveryResult{}, err
}

func TestNotificationClientForwardsTheReceivedInternalJWT(t *testing.T) {
	t.Parallel()

	service := &fakeNotificationService{response: &notificationv1.SendPushResponse{}}
	client, authorization := newDeliveryCoordinationClient(t, observationServiceToken, &pushingDeliveryCoordination{
		notifier: newNotificationClient(t, service, time.Minute),
	})

	if _, err := client.RequestProposalDelivery(authorized(authorization), &operationv1.RequestProposalDeliveryRequest{}); err != nil {
		t.Fatalf("RequestProposalDelivery: %v", err)
	}

	if service.authorization != authorization {
		t.Errorf("forwarded Authorization = %q, want the received %q", service.authorization, authorization)
	}
}
