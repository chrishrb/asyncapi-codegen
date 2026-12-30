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

func TestDroppedMessagesDoNotBlockTheNextOnes(t *testing.T) {
	broker := &fakeBroker{messages: make(chan extensions.AcknowledgeableBrokerMessage)}
	ctx := context.WithValue(context.Background(), extensions.ContextKeyIsVersion, "1.0.0")
	sub, err := NewWrapper(broker).Subscribe(ctx, "orders")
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
	requireFinished(send(map[string][]byte{}))

	send(map[string][]byte{DefaultVersionHeaderKey: []byte("1.0.0")})
	select {
	case <-sub.MessagesChannel():
	case <-time.After(5 * time.Second):
		require.Fail(t, "message with a registered version not received")
	}
}
