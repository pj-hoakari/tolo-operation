package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/pj-hoakari/internal-jwt-handling/jwks"
	"github.com/pj-hoakari/internal-jwt-handling/jwtgen"
	"github.com/pj-hoakari/internal-jwt-handling/verifier"
	notificationv1 "github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1"
	"github.com/pj-hoakari/tolo-notification/gen/tolo/notification/v1/notificationv1connect"

	connectinfra "github.com/pj-hoakari/tolo-operation/internal/infra/connect"
)

func TestIssuedTokenVerifiesAgainstServedJWKS(t *testing.T) {
	generator, err := jwtgen.NewGenerator("")
	if err != nil {
		t.Fatal(err)
	}

	mux, err := newMux(generator)
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(mux)
	defer srv.Close()

	body := `{"token_use":"event_access","tenant_id":"0123456789abcdef","event_id":"fedcba9876543210","subject":"staff-user-1","scope":"events.operate","ttl":"5m"}`

	res, err := http.Post(srv.URL+"/token", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Fatalf("POST /token status = %d", res.StatusCode)
	}

	var output jwtgen.Output
	if err := json.NewDecoder(res.Body).Decode(&output); err != nil {
		t.Fatal(err)
	}

	cache, err := jwks.New(jwks.Config{URL: srv.URL + "/.well-known/jwks.json"})
	if err != nil {
		t.Fatal(err)
	}

	tokenVerifier, err := verifier.New(connectinfra.DefaultInternalJWTIssuer, connectinfra.DefaultInternalJWTAudience, cache)
	if err != nil {
		t.Fatal(err)
	}

	claims, err := tokenVerifier.Verify(t.Context(), output.Token)
	if err != nil {
		t.Fatalf("verify issued token: %v", err)
	}

	if claims.TokenUse != "event_access" || claims.TenantPublicID != "0123456789abcdef" ||
		claims.EventPublicID != "fedcba9876543210" || claims.Subject != "staff-user-1" ||
		claims.Scope != "events.operate" {
		t.Fatalf("claims = %+v", claims)
	}

	if got := claims.ExpiresAt.Sub(claims.IssuedAt.Time); got != 5*time.Minute {
		t.Fatalf("token lifetime = %v, want 5m", got)
	}
}

func TestSendPushAnswersSentForEachRecipient(t *testing.T) {
	generator, err := jwtgen.NewGenerator("")
	if err != nil {
		t.Fatal(err)
	}

	mux, err := newMux(generator)
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := notificationv1connect.NewNotificationServiceClient(connectrpc.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))

	res, err := client.SendPush(t.Context(), &notificationv1.SendPushRequest{RecipientUserIds: []string{"staff-a", "staff-b"}})
	if err != nil {
		t.Fatalf("SendPush: %v", err)
	}

	if len(res.GetResults()) != 2 {
		t.Fatalf("results = %v, want one per recipient", res.GetResults())
	}

	for i, userID := range []string{"staff-a", "staff-b"} {
		if got := res.GetResults()[i]; got.GetUserId() != userID || got.GetStatus() != notificationv1.PushStatus_PUSH_STATUS_SENT {
			t.Errorf("result %d = %v, want SENT for %s", i, got, userID)
		}
	}
}
