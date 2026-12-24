package pubsub_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	gcpubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats.go"
	natsjetstream "github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	tcpubsub "github.com/testcontainers/testcontainers-go/modules/gcloud/pubsub"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	operationv1 "github.com/pj-hoakari/tolo-operation/gen/tolo/operation/v1"
	"github.com/pj-hoakari/tolo-operation/internal/domain"
	"github.com/pj-hoakari/tolo-operation/internal/infra/pubsub"
)

const (
	emulatorImage = "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators"
	natsImage     = "nats:2-alpine@sha256:7ae34c25dfd6fe2e01c6483eabef20d796690fdcac6c4d94ca780a6cf9877fde"
)

func TestGoogleCloudPublisherKeepsOrderPerEventID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := tcpubsub.Run(ctx, emulatorImage)
	testcontainers.CleanupContainer(t, container)

	if err != nil {
		t.Fatalf("start Pub/Sub emulator: %v", err)
	}

	t.Setenv("PUBSUB_EMULATOR_HOST", container.URI())

	project := container.ProjectID()
	topic := string(domain.TopicGuestMessages)
	subscription := subscribe(ctx, t, project, topic)

	google, err := pubsub.NewGooglePublisher(project)
	if err != nil {
		t.Fatalf("NewGooglePublisher: %v", err)
	}

	t.Cleanup(func() {
		if err := google.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	publisher := pubsub.NewOutboxPublisher(google)

	eventIDs := []string{"event-a", "event-b"}
	sent := map[string][]*operationv1.GuestMessagesUpdate{}

	for n := range 3 {
		for _, eventID := range eventIDs {
			update := &operationv1.GuestMessagesUpdate{EventId: eventID, RevokedMessageIds: []string{fmt.Sprintf("message-%d", n)}}

			message, err := domain.NewOutboxMessage(domain.TopicGuestMessages, eventID, update)
			if err != nil {
				t.Fatalf("NewOutboxMessage: %v", err)
			}

			if err := publisher.Publish(ctx, message); err != nil {
				t.Fatalf("Publish %s #%d: %v", eventID, n, err)
			}

			sent[eventID] = append(sent[eventID], update)
		}
	}

	received := receive(ctx, t, subscription, 6)

	for _, eventID := range eventIDs {
		got := received[eventID]
		if !slices.EqualFunc(got, sent[eventID], func(a, b *operationv1.GuestMessagesUpdate) bool { return proto.Equal(a, b) }) {
			t.Errorf("ordering key %s received %v, want %v in publish order", eventID, got, sent[eventID])
		}
	}
}

func TestNATSPublisherSetsTheMaxAgeOnStreamsEvenWhenTheRelayCreatedThemFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := testcontainers.Run(ctx, natsImage,
		testcontainers.WithCmd("-js"),
		testcontainers.WithExposedPorts("4222/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready"), wait.ForListeningPort("4222/tcp")),
	)
	testcontainers.CleanupContainer(t, container)

	if err != nil {
		t.Fatalf("start NATS: %v", err)
	}

	url, err := container.PortEndpoint(ctx, "4222/tcp", "nats")
	if err != nil {
		t.Fatalf("PortEndpoint: %v", err)
	}

	conn, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect to NATS: %v", err)
	}

	t.Cleanup(conn.Close)

	js, err := natsjetstream.New(conn)
	if err != nil {
		t.Fatalf("open JetStream: %v", err)
	}

	relayCreated := string(domain.TopicRealtimeDelivery)
	if _, err := js.CreateStream(ctx, natsjetstream.StreamConfig{Name: relayCreated, Subjects: []string{relayCreated}}); err != nil {
		t.Fatalf("create the %s stream as the relay does: %v", relayCreated, err)
	}

	publisher, err := pubsub.NewNATSPublisher(ctx, url, 90*time.Minute)
	if err != nil {
		t.Fatalf("NewNATSPublisher: %v", err)
	}

	t.Cleanup(func() {
		if err := publisher.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	for _, topic := range []domain.Topic{domain.TopicGuestMessages, domain.TopicRealtimeDelivery} {
		stream, err := js.Stream(ctx, string(topic))
		if err != nil {
			t.Fatalf("look up the %s stream: %v", topic, err)
		}

		if got := stream.CachedInfo().Config.MaxAge; got != 90*time.Minute {
			t.Errorf("%s stream MaxAge = %v, want 1h30m", topic, got)
		}
	}
}

func subscribe(ctx context.Context, t *testing.T, project, topic string) *gcpubsub.Subscriber {
	t.Helper()

	client, err := gcpubsub.NewClient(ctx, project)
	if err != nil {
		t.Fatalf("connect to the emulator: %v", err)
	}

	t.Cleanup(func() { _ = client.Close() })

	topicName := fmt.Sprintf("projects/%s/topics/%s", project, topic)
	if _, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	subscriptionName := fmt.Sprintf("projects/%s/subscriptions/%s-test", project, topic)
	if _, err := client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                  subscriptionName,
		Topic:                 topicName,
		EnableMessageOrdering: true,
	}); err != nil {
		t.Fatalf("create subscription: %v", err)
	}

	return client.Subscriber(subscriptionName)
}

func receive(ctx context.Context, t *testing.T, subscriber *gcpubsub.Subscriber, want int) map[string][]*operationv1.GuestMessagesUpdate {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	var (
		mu       sync.Mutex
		count    int
		received = map[string][]*operationv1.GuestMessagesUpdate{}
	)

	err := subscriber.Receive(ctx, func(_ context.Context, msg *gcpubsub.Message) {
		msg.Ack()

		var update operationv1.GuestMessagesUpdate
		if err := proto.Unmarshal(msg.Data, &update); err != nil {
			t.Errorf("decode %x: %v", msg.Data, err)
		}

		mu.Lock()
		defer mu.Unlock()

		received[msg.OrderingKey] = append(received[msg.OrderingKey], &update)

		if count++; count == want {
			cancel()
		}
	})
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}

	if count != want {
		t.Fatalf("received %d messages, want %d", count, want)
	}

	return received
}

type recordingPublisher struct {
	messages []*message.Message
	err      error
}

func (p *recordingPublisher) Publish(_ string, messages ...*message.Message) error {
	p.messages = append(p.messages, messages...)

	return p.err
}

func (p *recordingPublisher) Close() error {
	return nil
}

func TestOutboxPublisherContinuesTheStoredTrace(t *testing.T) {
	const (
		traceID      = "4bf92f3577b34da6a3ce929d0e0e4736"
		writerSpanID = "00f067aa0ba902b7"
	)

	previousPropagator, previousProvider := otel.GetTextMapPropagator(), otel.GetTracerProvider()

	t.Cleanup(func() {
		otel.SetTextMapPropagator(previousPropagator)
		otel.SetTracerProvider(previousProvider)
	})

	otel.SetTextMapPropagator(propagation.TraceContext{})

	tests := []struct {
		name         string
		traceContext map[string]string
		err          error
		wantStatus   codes.Code
	}{
		{"published", map[string]string{"traceparent": "00-" + traceID + "-" + writerSpanID + "-01"}, nil, codes.Unset},
		{"failed", map[string]string{"traceparent": "00-" + traceID + "-" + writerSpanID + "-01"}, errors.New("broker down"), codes.Error},
		{"stored without a trace", map[string]string{}, nil, codes.Unset},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spans := tracetest.NewSpanRecorder()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))

			recorder := &recordingPublisher{messages: nil, err: tt.err}
			outbox := domain.OutboxMessage{
				Topic: domain.TopicGuestMessages, OrderingKey: "event-1", Payload: []byte("payload"), TraceContext: tt.traceContext,
			}

			if err := pubsub.NewOutboxPublisher(recorder).Publish(context.Background(), outbox); !errors.Is(err, tt.err) {
				t.Fatalf("Publish error = %v, want %v", err, tt.err)
			}

			ended := spans.Ended()
			if len(ended) != 1 || len(recorder.messages) != 1 {
				t.Fatalf("ended %d spans and published %d messages, want 1 of each", len(ended), len(recorder.messages))
			}

			span := ended[0]
			if span.SpanKind() != trace.SpanKindProducer || span.Status().Code != tt.wantStatus {
				t.Errorf("span kind = %v, status = %v, want a producer span with status %v", span.SpanKind(), span.Status(), tt.wantStatus)
			}

			if len(tt.traceContext) == 0 {
				if span.Parent().IsValid() {
					t.Errorf("span parent = %v, want a new root", span.Parent())
				}
			} else if span.Parent().TraceID().String() != traceID || span.Parent().SpanID().String() != writerSpanID {
				t.Errorf("span parent = %v, want the span that wrote the outbox entry", span.Parent())
			}

			want := "00-" + span.SpanContext().TraceID().String() + "-" + span.SpanContext().SpanID().String() + "-01"
			if got := recorder.messages[0].Metadata.Get("traceparent"); got != want {
				t.Errorf("traceparent = %q, want the publish span %q", got, want)
			}
		})
	}
}
