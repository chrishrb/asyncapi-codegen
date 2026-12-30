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

type ctxKey struct{}

type fakeLogger struct {
	extensions.DummyLogger
	contexts chan context.Context
}

func (l fakeLogger) Error(ctx context.Context, _ string, _ ...extensions.LogInfo) {
	l.contexts <- ctx
}

func TestDroppedMessagesDoNotBlockTheNextOnes(t *testing.T) {
	broker := &fakeBroker{messages: make(chan extensions.AcknowledgeableBrokerMessage)}
	logger := fakeLogger{contexts: make(chan context.Context, 2)}
	ctx := context.WithValue(context.Background(), extensions.ContextKeyIsVersion, "1.0.0")
	sub, err := NewWrapper(broker, WithLogger(logger)).Subscribe(ctx, "orders")
	require.NoError(t, err)

	send := func(id string, headers map[string][]byte) <-chan struct{} {
		ack := fakeAcknowledgment{finished: make(chan struct{})}
		msg := extensions.NewAcknowledgeableBrokerMessage(extensions.BrokerMessage{Headers: headers}, ack)
		broker.messages <- msg.WithContext(context.WithValue(context.Background(), ctxKey{}, id))
		return ack.finished
	}
	requireFinished := func(finished <-chan struct{}) {
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			require.Fail(t, "message not finished")
		}
	}

	requireLogged := func(id string, version any) {
		logCtx := <-logger.contexts
		require.Equal(t, id, logCtx.Value(ctxKey{}))
		require.Equal(t, version, logCtx.Value(extensions.ContextKeyIsVersion))
		require.Equal(t, "orders", logCtx.Value(extensions.ContextKeyIsChannel))
		require.Equal(t, "reception", logCtx.Value(extensions.ContextKeyIsDirection))
	}

	requireFinished(send("a", map[string][]byte{DefaultVersionHeaderKey: []byte("2.0.0")}))
	requireLogged("a", "2.0.0")
	requireFinished(send("b", map[string][]byte{}))
	requireLogged("b", nil)

	send("c", map[string][]byte{DefaultVersionHeaderKey: []byte("1.0.0")})
	select {
	case <-sub.MessagesChannel():
	case <-time.After(5 * time.Second):
		require.Fail(t, "message with a registered version not received")
	}
}
