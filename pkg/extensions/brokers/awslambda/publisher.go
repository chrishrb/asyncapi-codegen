package awslambda

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	eventbridgetypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
)

const attributeTypeString = "String"

var (
	// ErrInvalidPublisher is raised when a publisher is not correctly configured.
	ErrInvalidPublisher = fmt.Errorf("%w: invalid publisher", extensions.ErrAsyncAPI)

	// ErrInvalidPayload is raised when a payload is not supported by the destination.
	ErrInvalidPayload = fmt.Errorf("%w: invalid payload", extensions.ErrAsyncAPI)

	// ErrUnsupportedHeader is raised when a header can not be sent to the destination.
	ErrUnsupportedHeader = fmt.Errorf("%w: unsupported header", extensions.ErrAsyncAPI)

	// ErrEventRejected is raised when EventBridge rejects an event.
	ErrEventRejected = fmt.Errorf("%w: event rejected by EventBridge", extensions.ErrAsyncAPI)
)

// Publisher sends the messages of a channel to their destination.
type Publisher interface {
	Publish(ctx context.Context, channel string, bm extensions.BrokerMessage) error
}

// SQSClient is the part of *sqs.Client used to publish messages.
type SQSClient interface {
	SendMessage(
		ctx context.Context, params *sqs.SendMessageInput, optFns ...func(*sqs.Options),
	) (*sqs.SendMessageOutput, error)
}

// SNSClient is the part of *sns.Client used to publish messages.
type SNSClient interface {
	Publish(
		ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options),
	) (*sns.PublishOutput, error)
}

// EventBridgeClient is the part of *eventbridge.Client used to publish messages.
type EventBridgeClient interface {
	PutEvents(
		ctx context.Context, params *eventbridge.PutEventsInput, optFns ...func(*eventbridge.Options),
	) (*eventbridge.PutEventsOutput, error)
}

func validatePublisher(publisher Publisher) error {
	if publisher == nil {
		return fmt.Errorf("%w: nil publisher", ErrInvalidPublisher)
	}

	if p, ok := publisher.(interface{ validate() error }); ok {
		if err := p.validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidPublisher, err)
		}
	}

	return nil
}

func validateDestination(hasClient bool, kind, destination string) error {
	switch {
	case !hasClient:
		return errors.New("nil client")
	case destination == "":
		return fmt.Errorf("empty %s", kind)
	case strings.HasSuffix(destination, fifoSuffix):
		return fmt.Errorf("publishing to FIFO %s %q is not supported", kind, destination)
	}
	return nil
}

// isAWSText reports whether data only has characters that SQS accepts, which are
// the ones of XML 1.0: https://www.w3.org/TR/REC-xml/#charsets
func isAWSText(data []byte) bool {
	return utf8.Valid(data) && !bytes.ContainsFunc(data, func(r rune) bool {
		switch r {
		case '\t', '\n', '\r':
			return false
		case 0xFFFE, 0xFFFF:
			return true
		}
		return r < ' '
	})
}

// SQSPublisher publishes messages to an SQS queue.
type SQSPublisher struct {
	client   SQSClient
	queueURL string
}

// SQSQueue creates a publisher that sends messages to a standard SQS queue.
func SQSQueue(client SQSClient, queueURL string) *SQSPublisher {
	return &SQSPublisher{client: client, queueURL: queueURL}
}

func (p *SQSPublisher) validate() error {
	return validateDestination(p.client != nil, "queue", p.queueURL)
}

// Publish sends the message to the queue, with its headers as message attributes.
func (p *SQSPublisher) Publish(ctx context.Context, _ string, bm extensions.BrokerMessage) error {
	if !isAWSText(bm.Payload) {
		return fmt.Errorf("%w: SQS requires text without control characters", ErrInvalidPayload)
	}

	attributes := make(map[string]sqstypes.MessageAttributeValue, len(bm.Headers))
	for name, value := range bm.Headers {
		switch {
		case len(value) == 0: // Rejected by AWS
		case isAWSText(value):
			attributes[name] = sqstypes.MessageAttributeValue{
				DataType:    aws.String(attributeTypeString),
				StringValue: aws.String(string(value)),
			}
		default:
			attributes[name] = sqstypes.MessageAttributeValue{
				DataType:    aws.String(attributeTypeBinary),
				BinaryValue: value,
			}
		}
	}

	_, err := p.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:          aws.String(p.queueURL),
		MessageBody:       aws.String(string(bm.Payload)),
		MessageAttributes: attributes,
	})
	return err
}

// SNSPublisher publishes messages to an SNS topic.
type SNSPublisher struct {
	client   SNSClient
	topicARN string
}

// SNSTopic creates a publisher that sends messages to a standard SNS topic.
func SNSTopic(client SNSClient, topicARN string) *SNSPublisher {
	return &SNSPublisher{client: client, topicARN: topicARN}
}

func (p *SNSPublisher) validate() error {
	return validateDestination(p.client != nil, "topic", p.topicARN)
}

// Publish sends the message to the topic, with its headers as message attributes.
func (p *SNSPublisher) Publish(ctx context.Context, _ string, bm extensions.BrokerMessage) error {
	if !utf8.Valid(bm.Payload) {
		return fmt.Errorf("%w: SNS requires text", ErrInvalidPayload)
	}

	attributes := make(map[string]snstypes.MessageAttributeValue, len(bm.Headers))
	for name, value := range bm.Headers {
		switch {
		case len(value) == 0: // Rejected by AWS
		case isAWSText(value):
			attributes[name] = snstypes.MessageAttributeValue{
				DataType:    aws.String(attributeTypeString),
				StringValue: aws.String(string(value)),
			}
		default:
			attributes[name] = snstypes.MessageAttributeValue{
				DataType:    aws.String(attributeTypeBinary),
				BinaryValue: value,
			}
		}
	}

	_, err := p.client.Publish(ctx, &sns.PublishInput{
		TopicArn:          aws.String(p.topicARN),
		Message:           aws.String(string(bm.Payload)),
		MessageAttributes: attributes,
	})
	return err
}

// EventBridgePublisher publishes messages to an EventBridge event bus.
type EventBridgePublisher struct {
	client     EventBridgeClient
	bus        string
	source     string
	detailType string
}

// EventBridgeOption is a function that can be used to configure an EventBridge
// publisher. Example: WithDetailType().
type EventBridgeOption func(publisher *EventBridgePublisher)

// WithDetailType set the detail type of the events, which is the channel address
// by default.
func WithDetailType(detailType string) EventBridgeOption {
	return func(publisher *EventBridgePublisher) {
		publisher.detailType = detailType
	}
}

// EventBridge creates a publisher that sends messages to an event bus, given by
// name or ARN. The source is required by EventBridge on every event.
func EventBridge(
	client EventBridgeClient,
	bus, source string,
	options ...EventBridgeOption,
) *EventBridgePublisher {
	publisher := &EventBridgePublisher{client: client, bus: bus, source: source}
	for _, option := range options {
		option(publisher)
	}
	return publisher
}

func (p *EventBridgePublisher) validate() error {
	switch {
	case p.client == nil:
		return errors.New("nil client")
	case p.bus == "":
		return errors.New("empty event bus")
	case p.source == "":
		return errors.New("empty event source")
	}
	return nil
}

// Publish sends the message as the detail of an event. The detail-type and
// source headers override the ones of the publisher; as EventBridge has no
// equivalent for them, any other header is an error.
func (p *EventBridgePublisher) Publish(ctx context.Context, channel string, bm extensions.BrokerMessage) error {
	if !isJSONObject(bm.Payload) {
		return fmt.Errorf("%w: EventBridge requires a JSON object", ErrInvalidPayload)
	}

	source, detailType := p.source, p.detailType
	if detailType == "" {
		detailType = channel
	}

	for name, value := range bm.Headers {
		switch {
		case len(value) == 0:
		case name == headerDetailType:
			detailType = string(value)
		case name == headerSource:
			source = string(value)
		default:
			return fmt.Errorf("%w: EventBridge can not carry %q", ErrUnsupportedHeader, name)
		}
	}

	output, err := p.client.PutEvents(ctx, &eventbridge.PutEventsInput{
		Entries: []eventbridgetypes.PutEventsRequestEntry{{
			EventBusName: aws.String(p.bus),
			Source:       aws.String(source),
			DetailType:   aws.String(detailType),
			Detail:       aws.String(string(bm.Payload)),
		}},
	})
	if err != nil {
		return err
	}

	return rejectedEventError(output)
}

// rejectedEventError is needed as PutEvents succeeds even if the event is rejected.
func rejectedEventError(output *eventbridge.PutEventsOutput) error {
	if output.FailedEntryCount == 0 {
		return nil
	}

	for _, entry := range output.Entries {
		if entry.ErrorCode != nil {
			return fmt.Errorf("%w: %s: %s", ErrEventRejected, *entry.ErrorCode, aws.ToString(entry.ErrorMessage))
		}
	}
	return ErrEventRejected
}
