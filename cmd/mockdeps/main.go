package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/pj-hoakari/internal-jwt-handling/jwtgen"
	notificationv1 "github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1"
	"github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1/notificationv1connect"

	connectinfra "github.com/pj-hoakari/tolo-operation/internal/infra/connect"
)

func main() {
	mux, err := newMux()
	if err != nil {
		slog.Error("build handler failed", "error", err)
		os.Exit(1)
	}

	server := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	slog.Info("mockdeps listening", "addr", server.Addr)

	if err := server.ListenAndServe(); err != nil {
		slog.Error("mockdeps failed", "error", err)
		os.Exit(1)
	}
}

func newMux() (*http.ServeMux, error) {
	mux, err := jwtgen.NewServeMux(jwtgen.Config{
		Issuer:         connectinfra.DefaultInternalJWTIssuer,
		Audience:       connectinfra.DefaultInternalJWTAudience,
		TokenUse:       "",
		TenantPublicID: "",
		EventPublicID:  "",
		Scope:          "",
		OriginSub:      "",
		Txn:            "",
		Subject:        "",
		KeyID:          "",
		TTL:            10 * time.Minute,
	})
	if err != nil {
		return nil, err
	}

	server := connectrpc.NewServer()
	notificationv1connect.RegisterNotificationServiceHandler(server, notificationService{})
	connecthttp.Mount(mux, server)

	return mux, nil
}

type notificationService struct{}

func (notificationService) SendPush(ctx context.Context, req *notificationv1.SendPushRequest) (*notificationv1.SendPushResponse, error) {
	slog.InfoContext(ctx, "push requested",
		"tenant_id", req.GetTenantId(), "event_id", req.GetEventId(),
		"recipient_user_ids", req.GetRecipientUserIds(), "title", req.GetMessage().GetTitle(), "data", req.GetMessage().GetData())

	results := make([]*notificationv1.PushResult, 0, len(req.GetRecipientUserIds()))
	for _, userID := range req.GetRecipientUserIds() {
		results = append(results, &notificationv1.PushResult{
			UserId:        userID,
			DeviceId:      "mock-device",
			Status:        notificationv1.PushStatus_PUSH_STATUS_SENT,
			FailureReason: "",
		})
	}

	return &notificationv1.SendPushResponse{Results: results}, nil
}
