// Package awslambda connects generated controllers to AWS Lambda functions that
// are invoked by SQS or SNS, and publishes to SQS, SNS and EventBridge.
package awslambda

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions/brokers"
)

// Check that it still fills the interface.
var _ extensions.BrokerController = (*Controller)(nil)

const (
	// DefaultDeadlineMargin is the default time kept before the deadline of the
	// Lambda to report the failed messages.
	DefaultDeadlineMargin = 500 * time.Millisecond

	fifoSuffix = ".fifo"
)

var (
	// ErrNoSubscription is raised when a message is received on a channel that has no subscription.
	ErrNoSubscription = fmt.Errorf("%w: no subscription for the channel", extensions.ErrAsyncAPI)

	// ErrMessageNotAcknowledged is raised when a message has not been processed successfully.
	ErrMessageNotAcknowledged = fmt.Errorf("%w: message not acknowledged", extensions.ErrAsyncAPI)

	// ErrNoPublisher is raised when publishing on a channel that has no publisher.
	ErrNoPublisher = fmt.Errorf("%w: no publisher for the channel", extensions.ErrAsyncAPI)
)

// Controller is the AWS Lambda implementation for asyncapi-codegen.
type Controller struct {
	logger          extensions.Logger
	channelMapping  map[string]string
	deadlineMargin  time.Duration
	unwrapEnvelopes bool

	publisher         Publisher
	channelPublishers map[string]Publisher

	subscriptions      map[string]extensions.BrokerChannelSubscription
	subscriptionsMutex sync.RWMutex
}

// ControllerOption is a function that can be used to configure an AWS Lambda controller
// Examples: WithPublisher(), WithChannelMapping().
type ControllerOption func(controller *Controller) error

// NewController creates a new AWS Lambda controller.
func NewController(options ...ControllerOption) (*Controller, error) {
	controller := &Controller{
		logger:            extensions.DummyLogger{},
		channelMapping:    make(map[string]string),
		deadlineMargin:    DefaultDeadlineMargin,
		unwrapEnvelopes:   true,
		channelPublishers: make(map[string]Publisher),
		subscriptions:     make(map[string]extensions.BrokerChannelSubscription),
	}

	for _, option := range options {
		if err := option(controller); err != nil {
			return nil, fmt.Errorf("could not apply option to controller: %w", err)
		}
	}

	return controller, nil
}

// WithLogger set a custom logger that will log operations on broker controller.
func WithLogger(logger extensions.Logger) ControllerOption {
	return func(controller *Controller) error {
		controller.logger = logger
		return nil
	}
}

// WithChannelMapping maps queues and topics, given by ARN or by name, to channel
// addresses. An ARN takes precedence over a name. By default, the name of the
// queue or topic is the channel address.
func WithChannelMapping(mapping map[string]string) ControllerOption {
	return func(controller *Controller) error {
		for source, channel := range mapping {
			controller.channelMapping[source] = channel
		}
		return nil
	}
}

// WithDeadlineMargin set the time kept before the deadline of the Lambda to
// report the failed messages. The context of the messages expires that much
// earlier than the Lambda, but never before half of its remaining time.
func WithDeadlineMargin(margin time.Duration) ControllerOption {
	return func(controller *Controller) error {
		controller.deadlineMargin = margin
		return nil
	}
}

// WithoutEnvelopeUnwrapping keeps the SNS envelopes found in SQS messages, and
// the EventBridge envelopes found in SQS and SNS messages, for AsyncAPI documents
// that describe the envelope itself.
func WithoutEnvelopeUnwrapping() ControllerOption {
	return func(controller *Controller) error {
		controller.unwrapEnvelopes = false
		return nil
	}
}

// WithPublisher set the publisher used for every channel that has no specific one.
func WithPublisher(publisher Publisher) ControllerOption {
	return func(controller *Controller) error {
		if err := validatePublisher(publisher); err != nil {
			return err
		}
		controller.publisher = publisher
		return nil
	}
}

// WithChannelPublisher set the publisher used for a channel address.
func WithChannelPublisher(channel string, publisher Publisher) ControllerOption {
	return func(controller *Controller) error {
		if err := validatePublisher(publisher); err != nil {
			return fmt.Errorf("channel %q: %w", channel, err)
		}
		controller.channelPublishers[channel] = publisher
		return nil
	}
}

// Publish a message to the broker.
func (c *Controller) Publish(ctx context.Context, channel string, bm extensions.BrokerMessage) error {
	publisher, exists := c.channelPublishers[channel]
	if !exists {
		publisher = c.publisher
	}
	if publisher == nil {
		return fmt.Errorf("%w: %q", ErrNoPublisher, channel)
	}

	return publisher.Publish(ctx, channel, bm)
}

// Subscribe to messages from the broker.
func (c *Controller) Subscribe(_ context.Context, channel string) (extensions.BrokerChannelSubscription, error) {
	c.subscriptionsMutex.Lock()
	defer c.subscriptionsMutex.Unlock()

	if _, exists := c.subscriptions[channel]; exists {
		return extensions.BrokerChannelSubscription{}, fmt.Errorf("%w: %q", extensions.ErrAlreadySubscribedChannel, channel)
	}

	sub := extensions.NewBrokerChannelSubscription(
		make(chan extensions.AcknowledgeableBrokerMessage, brokers.BrokerMessagesQueueSize),
		// Unbuffered, otherwise Cancel can read its own request and lose it
		make(chan any),
	)
	c.subscriptions[channel] = sub

	sub.WaitForCancellationAsync(func() {
		c.subscriptionsMutex.Lock()
		defer c.subscriptionsMutex.Unlock()
		delete(c.subscriptions, channel)
	})

	return sub, nil
}

func (c *Controller) channelFromARN(arn string) string {
	if channel, exists := c.channelMapping[arn]; exists {
		return channel
	}

	name := arn[strings.LastIndex(arn, ":")+1:]
	if channel, exists := c.channelMapping[name]; exists {
		return channel
	}

	return name
}
