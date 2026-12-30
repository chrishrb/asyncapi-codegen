package versioning

import (
	"context"
	"testing"
	"time"

	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/stretchr/testify/require"
)

type fakeBroker struct {
	messages chan extensions.AcknowledgeableBrokerMessage
}

func (f *fakeBroker) Publish(context.Context, string, extensions.BrokerMessage) error {
	return nil
}

func (f *fakeBroker) Subscribe(context.Context, string) (extensions.BrokerChannelSubscription, error) {
	return extensions.NewBrokerChannelSubscription(f.messages, make(chan any)), nil
}

type fakeAcknowledgment struct {
	finished chan struct{}
}

func (fakeAcknowledgment) AckMessage()        {}
func (fakeAcknowledgment) NakMessage()        {}
func (f fakeAcknowledgment) MessageFinished() { close(f.finished) }

type fakeLogger struct {
	extensions.DummyLogger
	versions chan any
}

func (l fakeLogger) Error(ctx context.Context, _ string, _ ...extensions.LogInfo) {
	l.versions <- ctx.Value(extensions.ContextKeyIsVersion)
}

func TestDroppedMessagesDoNotBlockTheNextOnes(t *testing.T) {
	broker := &fakeBroker{messages: make(chan extensions.AcknowledgeableBrokerMessage)}
	logger := fakeLogger{versions: make(chan any, 2)}
	ctx := context.WithValue(context.Background(), extensions.ContextKeyIsVersion, "1.0.0")
	sub, err := NewWrapper(broker, WithLogger(logger)).Subscribe(ctx, "orders")
	require.NoError(t, err)

	send := func(headers map[string][]byte) <-chan struct{} {
		ack := fakeAcknowledgment{finished: make(chan struct{})}
		broker.messages <- extensions.NewAcknowledgeableBrokerMessage(extensions.BrokerMessage{Headers: headers}, ack)
		return ack.finished
	}
	requireFinished := func(finished <-chan struct{}) {
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			require.Fail(t, "message not finished")
		}
	}

	requireFinished(send(map[string][]byte{DefaultVersionHeaderKey: []byte("2.0.0")}))
	require.Equal(t, "2.0.0", <-logger.versions)
	requireFinished(send(map[string][]byte{}))
	require.Equal(t, "1.0.0", <-logger.versions, "context of the previous message is still used")

	send(map[string][]byte{DefaultVersionHeaderKey: []byte("1.0.0")})
	select {
	case <-sub.MessagesChannel():
	case <-time.After(5 * time.Second):
		require.Fail(t, "message with a registered version not received")
	}
}
