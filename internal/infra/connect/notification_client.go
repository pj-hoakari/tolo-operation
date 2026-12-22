package connect

import (
	"context"
	"fmt"
	"time"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	notificationv1 "github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1"
	"github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1/notificationv1connect"

	"github.com/pj-hoakari/tolo-operation/internal/application"
)

type NotificationClient struct {
	client  notificationv1connect.NotificationServiceClient
	timeout time.Duration
}

func NewNotificationClient(httpClient connecthttp.HTTPClient, baseURL string, timeout time.Duration) *NotificationClient {
	return &NotificationClient{
		client: notificationv1connect.NewNotificationServiceClient(
			connectrpc.NewClient(connecthttp.NewTransport(httpClient, baseURL), forwardAuthorization()),
		),
		timeout: timeout,
	}
}

func (c *NotificationClient) SendPush(ctx context.Context, request application.PushRequest) ([]application.PushResult, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	response, err := c.client.SendPush(ctx, &notificationv1.SendPushRequest{
		EventId:          request.EventID,
		RecipientUserIds: request.RecipientUserIDs,
		Message: &notificationv1.PushMessage{
			Title: request.Message.Title,
			Body:  request.Message.Body,
			Data:  request.Message.Data,
		},
		TenantId: request.TenantPublicID,
	})
	if err != nil {
		return nil, fmt.Errorf("call SendPush: %w", err)
	}

	results := make([]application.PushResult, 0, len(response.GetResults()))
	for _, result := range response.GetResults() {
		results = append(results, application.PushResult{
			UserID:        result.GetUserId(),
			DeviceID:      result.GetDeviceId(),
			Sent:          result.GetStatus() == notificationv1.PushStatus_PUSH_STATUS_SENT,
			FailureReason: result.GetFailureReason(),
		})
	}

	return results, nil
}
