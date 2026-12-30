package awslambda

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	queueARN = "arn:aws:sqs:eu-west-1:123456789012:orders"
	topicARN = "arn:aws:sns:eu-west-1:123456789012:orders"
)

type handler func(msg *extensions.AcknowledgeableBrokerMessage)

func ackAll(msg *extensions.AcknowledgeableBrokerMessage) { msg.Ack() }

func nakPayload(payload string) handler {
	return func(msg *extensions.AcknowledgeableBrokerMessage) {
		if string(msg.Payload) == payload {
			msg.Nak()
			return
		}
		msg.Ack()
	}
}

// consume acts as the generated code and returns the messages it has received.
func consume(t *testing.T, c *Controller, channel string, fn handler) <-chan extensions.BrokerMessage {
	t.Helper()

	sub, err := c.Subscribe(context.Background(), channel)
	require.NoError(t, err)

	received := make(chan extensions.BrokerMessage, 10)
	go func() {
		for msg := range sub.MessagesChannel() {
			received <- msg.BrokerMessage
			fn(&msg)
			msg.Done()
		}
	}()
	t.Cleanup(func() { sub.Cancel(context.Background()) })

	return received
}

func newController(t *testing.T, options ...ControllerOption) *Controller {
	t.Helper()
	c, err := NewController(options...)
	require.NoError(t, err)
	return c
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func sqsEvent(arn string, bodies ...string) events.SQSEvent {
	var event events.SQSEvent
	for _, body := range bodies {
		event.Records = append(event.Records, events.SQSMessage{
			MessageId: "id-" + body, Body: body, EventSourceARN: arn,
		})
	}
	return event
}

func failures(ids ...string) events.SQSEventResponse {
	response := events.SQSEventResponse{BatchItemFailures: []events.SQSBatchItemFailure{}}
	for _, id := range ids {
		response.BatchItemFailures = append(response.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: id})
	}
	return response
}

const snsEnvelope = `{
	"Type": "Notification", "MessageId": "1", "TopicArn": "arn:aws:sns:eu-west-1:123456789012:other",
	"Message": "{\"id\":\"1\"}", "Timestamp": "2021-02-16T21:41:19.978Z",
	"MessageAttributes": {
		"text": {"Type": "String", "Value": "value"},
		"bin": {"Type": "Binary", "Value": "AP8="}
	}
}`

const eventBridgeEnvelope = `{
	"version": "0", "id": "1", "detail-type": "orders-created", "source": "my.service",
	"account": "123456789012", "time": "2024-01-15T10:30:00Z", "region": "eu-west-1",
	"resources": [], "detail": {"id":"1"}
}`

var eventBridgeHeaders = map[string]string{
	"detail-type": "orders-created", "source": "my.service", "id": "1",
	"account": "123456789012", "time": "2024-01-15T10:30:00Z", "region": "eu-west-1",
}

func snsEnvelopeOf(t *testing.T, message string) string {
	t.Helper()
	envelope, err := json.Marshal(map[string]string{
		"Type": "Notification", "MessageId": "1", "TopicArn": topicARN, "Message": message,
	})
	require.NoError(t, err)
	return string(envelope)
}

func TestHandleSQSMessages(t *testing.T) {
	tests := map[string]struct {
		body    string
		options []ControllerOption
		payload string
		headers map[string]string
	}{
		"raw": {
			body: `{"id":"1"}`, payload: `{"id":"1"}`, headers: map[string]string{},
		},
		"not JSON": {
			body: "hello", payload: "hello", headers: map[string]string{},
		},
		"SNS envelope": {
			body: snsEnvelope, payload: `{"id":"1"}`,
			headers: map[string]string{"text": "value", "bin": "\x00\xff"},
		},
		"EventBridge envelope": {
			body: eventBridgeEnvelope, payload: `{"id":"1"}`, headers: eventBridgeHeaders,
		},
		"EventBridge envelope in an SNS envelope": {
			body: snsEnvelopeOf(t, eventBridgeEnvelope), payload: `{"id":"1"}`, headers: eventBridgeHeaders,
		},
		"SNS envelope kept": {
			body: snsEnvelope, options: []ControllerOption{WithoutEnvelopeUnwrapping()},
			payload: snsEnvelope, headers: map[string]string{},
		},
		"EventBridge envelope kept": {
			body: eventBridgeEnvelope, options: []ControllerOption{WithoutEnvelopeUnwrapping()},
			payload: eventBridgeEnvelope, headers: map[string]string{},
		},
		"payload similar to an EventBridge envelope": {
			body: `{"id":"1","source":"web","detail":{}}`, payload: `{"id":"1","source":"web","detail":{}}`,
			headers: map[string]string{},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := newController(t, tt.options...)
			received := consume(t, c, "orders", ackAll)

			response, err := c.HandleSQS(testContext(t), sqsEvent(queueARN, tt.body))
			require.NoError(t, err)
			assert.Equal(t, failures(), response)

			msg := <-received
			assert.Equal(t, tt.payload, string(msg.Payload))
			assert.Equal(t, tt.headers, headersAsStrings(msg))
		})
	}
}

func headersAsStrings(msg extensions.BrokerMessage) map[string]string {
	headers := make(map[string]string, len(msg.Headers))
	for name, value := range msg.Headers {
		headers[name] = string(value)
	}
	return headers
}

func TestHandleSQSFromJSONEvent(t *testing.T) {
	var event events.SQSEvent
	require.NoError(t, json.Unmarshal([]byte(`{"Records": [{
		"messageId": "1", "body": "hello", "eventSource": "aws:sqs",
		"eventSourceARN": "arn:aws:sqs:eu-west-1:123456789012:orders",
		"messageAttributes": {
			"text": {"stringValue": "value", "stringListValues": [], "binaryListValues": [], "dataType": "String"},
			"bin": {"binaryValue": "AP8=", "stringListValues": [], "binaryListValues": [], "dataType": "Binary"}
		}
	}]}`), &event))

	c := newController(t)
	received := consume(t, c, "orders", ackAll)

	_, err := c.HandleSQS(testContext(t), event)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"text": "value", "bin": "\x00\xff"}, headersAsStrings(<-received))
}

func TestHandleSQSFailures(t *testing.T) {
	t.Run("standard queue continues after a failure", func(t *testing.T) {
		c := newController(t)
		received := consume(t, c, "orders", nakPayload("b"))

		response, err := c.HandleSQS(testContext(t), sqsEvent(queueARN, "a", "b", "c"))
		require.NoError(t, err)
		assert.Equal(t, failures("id-b"), response)
		assert.Len(t, received, 3)
	})

	t.Run("FIFO queue stops at the first failure", func(t *testing.T) {
		c := newController(t)
		received := consume(t, c, "orders.fifo", nakPayload("b"))

		response, err := c.HandleSQS(testContext(t), sqsEvent(queueARN+".fifo", "a", "b", "c"))
		require.NoError(t, err)
		assert.Equal(t, failures("id-b", "id-c"), response)
		assert.Len(t, received, 2)
	})

	t.Run("no subscription", func(t *testing.T) {
		response, err := newController(t).HandleSQS(testContext(t), sqsEvent(queueARN, "a"))
		require.NoError(t, err)
		assert.Equal(t, failures("id-a"), response)
	})

	t.Run("finished without acknowledgment", func(t *testing.T) {
		c := newController(t)
		consume(t, c, "orders", func(*extensions.AcknowledgeableBrokerMessage) {})

		response, err := c.HandleSQS(testContext(t), sqsEvent(queueARN, "a"))
		require.NoError(t, err)
		assert.Equal(t, failures("id-a"), response)
	})
}

func TestHandleSQSWaitsForTheEndOfProcessing(t *testing.T) {
	c := newController(t)
	finished := false
	consume(t, c, "orders", func(msg *extensions.AcknowledgeableBrokerMessage) {
		msg.Ack()
		time.Sleep(20 * time.Millisecond)
		finished = true
	})

	_, err := c.HandleSQS(testContext(t), sqsEvent(queueARN, "a"))
	require.NoError(t, err)
	assert.True(t, finished)
}

func TestHandleSQSDeadline(t *testing.T) {
	t.Run("messages expire before the Lambda", func(t *testing.T) {
		c := newController(t, WithDeadlineMargin(200*time.Millisecond))
		received := consume(t, c, "orders", func(msg *extensions.AcknowledgeableBrokerMessage) {
			if string(msg.Payload) == "a" {
				msg.Ack()
				return
			}
			<-msg.Context().Done()
			msg.Nak()
		})

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		response, err := c.HandleSQS(ctx, sqsEvent(queueARN, "a", "b", "c"))
		require.NoError(t, err)
		require.NoError(t, ctx.Err())
		assert.Equal(t, failures("id-b", "id-c"), response)
		assert.Len(t, received, 2)
	})

	t.Run("processing ignores the expiration", func(t *testing.T) {
		c := newController(t)
		release := make(chan struct{})
		consume(t, c, "orders", func(*extensions.AcknowledgeableBrokerMessage) { <-release })
		defer close(release)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		_, err := c.HandleSQS(ctx, sqsEvent(queueARN, "a"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestHandleSNS(t *testing.T) {
	var event events.SNSEvent
	require.NoError(t, json.Unmarshal([]byte(`{"Records": [
		{"EventSource": "aws:sns", "Sns": {
			"MessageId": "1", "Type": "Notification", "Message": "a",
			"TopicArn": "arn:aws:sns:eu-west-1:123456789012:orders",
			"MessageAttributes": {
				"text": {"Type": "String", "Value": "value"},
				"bin": {"Type": "Binary", "Value": "AP8="}
			}
		}}
	]}`), &event))

	t.Run("success", func(t *testing.T) {
		c := newController(t)
		received := consume(t, c, "orders", ackAll)

		require.NoError(t, c.HandleSNS(testContext(t), event))
		msg := <-received
		assert.Equal(t, "a", string(msg.Payload))
		assert.Equal(t, map[string]string{"text": "value", "bin": "\x00\xff"}, headersAsStrings(msg))
	})

	t.Run("failure", func(t *testing.T) {
		c := newController(t)
		consume(t, c, "orders", nakPayload("a"))
		require.ErrorIs(t, c.HandleSNS(testContext(t), event), ErrMessageNotAcknowledged)
	})

	t.Run("no subscription", func(t *testing.T) {
		require.ErrorIs(t, newController(t).HandleSNS(testContext(t), event), ErrNoSubscription)
	})
}

func TestHandleSNSFromEventBridge(t *testing.T) {
	event := events.SNSEvent{Records: []events.SNSEventRecord{{
		SNS: events.SNSEntity{TopicArn: topicARN, Message: eventBridgeEnvelope},
	}}}

	t.Run("unwrapped", func(t *testing.T) {
		c := newController(t)
		received := consume(t, c, "orders", ackAll)

		require.NoError(t, c.HandleSNS(testContext(t), event))
		msg := <-received
		assert.Equal(t, `{"id":"1"}`, string(msg.Payload))
		assert.Equal(t, eventBridgeHeaders, headersAsStrings(msg))
	})

	t.Run("kept", func(t *testing.T) {
		c := newController(t, WithoutEnvelopeUnwrapping())
		received := consume(t, c, "orders", ackAll)

		require.NoError(t, c.HandleSNS(testContext(t), event))
		assert.Equal(t, eventBridgeEnvelope, string((<-received).Payload))
	})
}

type fakeLogger struct {
	extensions.DummyLogger
	contexts chan context.Context
}

func (l fakeLogger) Error(ctx context.Context, _ string, _ ...extensions.LogInfo) {
	l.contexts <- ctx
}

func TestSQSMessageFromContext(t *testing.T) {
	event := sqsEvent(queueARN, snsEnvelope, "b")
	event.Records[0].Attributes = map[string]string{"ApproximateReceiveCount": "2"}

	logger := fakeLogger{contexts: make(chan context.Context, 1)}
	c := newController(t, WithLogger(logger))
	contexts := make(chan context.Context, len(event.Records))
	received := consume(t, c, "orders", func(msg *extensions.AcknowledgeableBrokerMessage) {
		contexts <- msg.Context()
		nakPayload("b")(msg)
	})

	_, err := c.HandleSQS(testContext(t), event)
	require.NoError(t, err)
	assert.Equal(t, `{"id":"1"}`, string((<-received).Payload))

	for _, record := range event.Records {
		ctx := <-contexts
		msg, ok := SQSMessageFromContext(ctx)
		assert.True(t, ok)
		assert.Equal(t, record, msg)

		_, ok = SNSMessageFromContext(ctx)
		assert.False(t, ok)
	}

	failed, ok := SQSMessageFromContext(<-logger.contexts)
	assert.True(t, ok)
	assert.Equal(t, event.Records[1], failed)

	_, ok = SQSMessageFromContext(context.Background())
	assert.False(t, ok)
}

func TestSNSMessageFromContext(t *testing.T) {
	event := events.SNSEvent{Records: []events.SNSEventRecord{
		{SNS: events.SNSEntity{MessageID: "1", TopicArn: topicARN, Message: "a", Subject: "first"}},
		{SNS: events.SNSEntity{MessageID: "2", TopicArn: topicARN, Message: "b"}},
	}}

	c := newController(t)
	contexts := make(chan context.Context, len(event.Records))
	consume(t, c, "orders", func(msg *extensions.AcknowledgeableBrokerMessage) {
		contexts <- msg.Context()
		msg.Ack()
	})

	require.NoError(t, c.HandleSNS(testContext(t), event))
	for _, record := range event.Records {
		ctx := <-contexts
		msg, ok := SNSMessageFromContext(ctx)
		assert.True(t, ok)
		assert.Equal(t, record.SNS, msg)

		_, ok = SQSMessageFromContext(ctx)
		assert.False(t, ok)
	}

	_, ok := SNSMessageFromContext(context.Background())
	assert.False(t, ok)
}

func TestChannelMapping(t *testing.T) {
	c := newController(t, WithChannelMapping(map[string]string{
		"orders": "by-name",
		topicARN: "by-arn",
	}))

	assert.Equal(t, "by-name", c.channelFromARN(queueARN))
	assert.Equal(t, "by-arn", c.channelFromARN(topicARN))
	assert.Equal(t, "other", c.channelFromARN("arn:aws:sqs:eu-west-1:123456789012:other"))
}

func TestSubscribe(t *testing.T) {
	c := newController(t)
	ctx := testContext(t)

	sub, err := c.Subscribe(ctx, "orders")
	require.NoError(t, err)

	_, err = c.Subscribe(ctx, "orders")
	require.ErrorIs(t, err, extensions.ErrAlreadySubscribedChannel)

	sub.Cancel(ctx)
	require.ErrorIs(t, c.transmit("orders", extensions.AcknowledgeableBrokerMessage{}), ErrNoSubscription)

	_, err = c.Subscribe(ctx, "orders")
	require.NoError(t, err)
}
