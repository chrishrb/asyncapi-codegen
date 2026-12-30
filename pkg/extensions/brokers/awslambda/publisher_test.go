package awslambda

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	eventbridgetypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const queueURL = "https://sqs.eu-west-1.amazonaws.com/123456789012/orders"

var (
	errAWS = errors.New("aws error")

	_ SQSClient         = (*sqs.Client)(nil)
	_ SNSClient         = (*sns.Client)(nil)
	_ EventBridgeClient = (*eventbridge.Client)(nil)
)

type fakeSQS struct {
	input *sqs.SendMessageInput
	err   error
}

func (f *fakeSQS) SendMessage(
	_ context.Context, input *sqs.SendMessageInput, _ ...func(*sqs.Options),
) (*sqs.SendMessageOutput, error) {
	f.input = input
	return &sqs.SendMessageOutput{}, f.err
}

type fakeSNS struct {
	input *sns.PublishInput
	err   error
}

func (f *fakeSNS) Publish(
	_ context.Context, input *sns.PublishInput, _ ...func(*sns.Options),
) (*sns.PublishOutput, error) {
	f.input = input
	return &sns.PublishOutput{}, f.err
}

type fakeEventBridge struct {
	input  *eventbridge.PutEventsInput
	output eventbridge.PutEventsOutput
	err    error
}

func (f *fakeEventBridge) PutEvents(
	_ context.Context, input *eventbridge.PutEventsInput, _ ...func(*eventbridge.Options),
) (*eventbridge.PutEventsOutput, error) {
	f.input = input
	return &f.output, f.err
}

func message(payload string, headers map[string]string) extensions.BrokerMessage {
	bm := extensions.BrokerMessage{Headers: make(map[string][]byte), Payload: []byte(payload)}
	for name, value := range headers {
		bm.Headers[name] = []byte(value)
	}
	return bm
}

func TestPublishSQS(t *testing.T) {
	client := &fakeSQS{}
	c := newController(t, WithPublisher(SQSQueue(client, queueURL)))

	bm := message("hello", map[string]string{"text": "value", "bin": "\x00\xff", "nul": "\x00\x01", "empty": ""})
	require.NoError(t, c.Publish(testContext(t), "orders", bm))
	assert.Equal(t, &sqs.SendMessageInput{
		QueueUrl:    aws.String(queueURL),
		MessageBody: aws.String("hello"),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{
			"text": {DataType: aws.String("String"), StringValue: aws.String("value")},
			"bin":  {DataType: aws.String("Binary"), BinaryValue: []byte("\x00\xff")},
			"nul":  {DataType: aws.String("Binary"), BinaryValue: []byte("\x00\x01")},
		},
	}, client.input)

	require.ErrorIs(t, c.Publish(testContext(t), "orders", message("\xff", nil)), ErrInvalidPayload)
	require.ErrorIs(t, c.Publish(testContext(t), "orders", message("\x00\x01", nil)), ErrInvalidPayload)

	client.err = errAWS
	require.ErrorIs(t, c.Publish(testContext(t), "orders", bm), errAWS)
}

func TestIsAWSText(t *testing.T) {
	for _, text := range []string{"", "hello", "\t\n\r ", "é€😀", "\ufffd"} {
		assert.True(t, isAWSText([]byte(text)), "%q", text)
	}
	for _, text := range []string{"\x00", "a\x08", "\x0b", "\x1f", "\ufffe", "\uffff", "\xff"} {
		assert.False(t, isAWSText([]byte(text)), "%q", text)
	}
}

func TestPublishSNS(t *testing.T) {
	client := &fakeSNS{}
	c := newController(t, WithPublisher(SNSTopic(client, topicARN)))

	bm := message("hello", map[string]string{"text": "value", "bin": "\x00\xff", "nul": "\x00\x01", "empty": ""})
	require.NoError(t, c.Publish(testContext(t), "orders", bm))
	assert.Equal(t, &sns.PublishInput{
		TopicArn: aws.String(topicARN),
		Message:  aws.String("hello"),
		MessageAttributes: map[string]snstypes.MessageAttributeValue{
			"text": {DataType: aws.String("String"), StringValue: aws.String("value")},
			"bin":  {DataType: aws.String("Binary"), BinaryValue: []byte("\x00\xff")},
			"nul":  {DataType: aws.String("Binary"), BinaryValue: []byte("\x00\x01")},
		},
	}, client.input)

	require.ErrorIs(t, c.Publish(testContext(t), "orders", message("\xff", nil)), ErrInvalidPayload)

	client.err = errAWS
	require.ErrorIs(t, c.Publish(testContext(t), "orders", bm), errAWS)
}

func TestPublishEventBridge(t *testing.T) {
	tests := map[string]struct {
		options    []EventBridgeOption
		headers    map[string]string
		source     string
		detailType string
	}{
		"channel as detail type": {source: "my.service", detailType: "orders"},
		"detail type option": {
			options: []EventBridgeOption{WithDetailType("option")},
			source:  "my.service", detailType: "option",
		},
		"headers": {
			options: []EventBridgeOption{WithDetailType("option")},
			headers: map[string]string{"detail-type": "header", "source": "other.service", "empty": ""},
			source:  "other.service", detailType: "header",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			client := &fakeEventBridge{}
			c := newController(t, WithPublisher(EventBridge(client, "my-bus", "my.service", tt.options...)))

			require.NoError(t, c.Publish(testContext(t), "orders", message(`{"id":"1"}`, tt.headers)))
			assert.Equal(t, []eventbridgetypes.PutEventsRequestEntry{{
				EventBusName: aws.String("my-bus"),
				Source:       aws.String(tt.source),
				DetailType:   aws.String(tt.detailType),
				Detail:       aws.String(`{"id":"1"}`),
			}}, client.input.Entries)
		})
	}
}

func TestPublishEventBridgeErrors(t *testing.T) {
	publish := func(t *testing.T, client *fakeEventBridge, bm extensions.BrokerMessage) error {
		t.Helper()
		c := newController(t, WithPublisher(EventBridge(client, "my-bus", "my.service")))
		return c.Publish(testContext(t), "orders", bm)
	}

	t.Run("unsupported header", func(t *testing.T) {
		client := &fakeEventBridge{}
		err := publish(t, client, message("{}", map[string]string{"correlationId": "1"}))
		require.ErrorIs(t, err, ErrUnsupportedHeader)
		require.ErrorContains(t, err, "correlationId")
		assert.Nil(t, client.input)
	})

	t.Run("payload is not an object", func(t *testing.T) {
		for _, payload := range []string{"", "hello", `"hello"`, "[]", "null", "{"} {
			client := &fakeEventBridge{}
			require.ErrorIs(t, publish(t, client, message(payload, nil)), ErrInvalidPayload, payload)
			assert.Nil(t, client.input)
		}
	})

	t.Run("rejected event", func(t *testing.T) {
		client := &fakeEventBridge{output: eventbridge.PutEventsOutput{
			FailedEntryCount: 1,
			Entries: []eventbridgetypes.PutEventsResultEntry{{
				ErrorCode: aws.String("InternalFailure"), ErrorMessage: aws.String("try again"),
			}},
		}}
		err := publish(t, client, message("{}", nil))
		require.ErrorIs(t, err, ErrEventRejected)
		require.ErrorContains(t, err, "InternalFailure: try again")
	})

	t.Run("failed call", func(t *testing.T) {
		require.ErrorIs(t, publish(t, &fakeEventBridge{err: errAWS}, message("{}", nil)), errAWS)
	})
}

func TestPublisherSelection(t *testing.T) {
	sqsClient, snsClient := &fakeSQS{}, &fakeSNS{}
	c := newController(t,
		WithPublisher(SQSQueue(sqsClient, queueURL)),
		WithChannelPublisher("invoices", SNSTopic(snsClient, topicARN)))

	require.NoError(t, c.Publish(testContext(t), "invoices", message("invoice", nil)))
	assert.Equal(t, "invoice", *snsClient.input.Message)
	assert.Nil(t, sqsClient.input)

	require.NoError(t, c.Publish(testContext(t), "orders", message("order", nil)))
	assert.Equal(t, "order", *sqsClient.input.MessageBody)

	require.ErrorIs(t, newController(t).Publish(testContext(t), "orders", message("order", nil)), ErrNoPublisher)
}

func TestInvalidPublishers(t *testing.T) {
	for name, publisher := range map[string]Publisher{
		"nil":                    nil,
		"SQS nil client":         SQSQueue(nil, queueURL),
		"SQS empty queue":        SQSQueue(&fakeSQS{}, ""),
		"SQS FIFO queue":         SQSQueue(&fakeSQS{}, queueURL+".fifo"),
		"SNS nil client":         SNSTopic(nil, topicARN),
		"SNS empty topic":        SNSTopic(&fakeSNS{}, ""),
		"SNS FIFO topic":         SNSTopic(&fakeSNS{}, topicARN+".fifo"),
		"EventBridge nil client": EventBridge(nil, "my-bus", "my.service"),
		"EventBridge no bus":     EventBridge(&fakeEventBridge{}, "", "my.service"),
		"EventBridge no source":  EventBridge(&fakeEventBridge{}, "my-bus", ""),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewController(WithPublisher(publisher))
			require.ErrorIs(t, err, ErrInvalidPublisher)

			_, err = NewController(WithChannelPublisher("orders", publisher))
			require.ErrorIs(t, err, ErrInvalidPublisher)
		})
	}
}
