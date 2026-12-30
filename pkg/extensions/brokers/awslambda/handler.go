package awslambda

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
)

type (
	sqsMessageKey struct{}
	snsMessageKey struct{}
)

// SQSMessageFromContext returns the SQS message being processed, as received by
// HandleSQS: its body still has the SNS or EventBridge envelope.
func SQSMessageFromContext(ctx context.Context) (events.SQSMessage, bool) {
	msg, ok := ctx.Value(sqsMessageKey{}).(events.SQSMessage)
	return msg, ok
}

// SNSMessageFromContext returns the SNS message being processed, as received by
// HandleSNS. It is not set for SNS messages received through SQS.
func SNSMessageFromContext(ctx context.Context) (events.SNSEntity, bool) {
	msg, ok := ctx.Value(snsMessageKey{}).(events.SNSEntity)
	return msg, ok
}

// HandleSQS is a Lambda handler that transmits the messages of an SQS event to
// their subscriptions and reports the ones that failed.
//
// The event source mapping must have ReportBatchItemFailures enabled, otherwise
// the failed messages are deleted from the queue.
func (c *Controller) HandleSQS(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
	msgCtx, cancel := c.messagesContext(ctx)
	defer cancel()

	response := events.SQSEventResponse{BatchItemFailures: []events.SQSBatchItemFailure{}}
	for i, record := range event.Records {
		recordCtx := context.WithValue(msgCtx, sqsMessageKey{}, record)
		err := c.process(ctx, recordCtx, record.EventSourceARN, c.brokerMessageFromSQS(record))
		if err == nil {
			continue
		}

		if ctx.Err() != nil {
			return events.SQSEventResponse{}, err
		}

		// Processing the messages that follow a failure would break the order of
		// a FIFO queue, so they all have to be retried.
		if strings.HasSuffix(record.EventSourceARN, fifoSuffix) {
			response.BatchItemFailures = append(response.BatchItemFailures, sqsFailures(event.Records[i:])...)
			return response, nil
		}

		response.BatchItemFailures = append(response.BatchItemFailures, sqsFailures(event.Records[i:i+1])...)
	}

	return response, nil
}

// HandleSNS is a Lambda handler that transmits the messages of an SNS event to
// their subscriptions. It returns an error if any of them failed, in order to
// let Lambda retry the event.
func (c *Controller) HandleSNS(ctx context.Context, event events.SNSEvent) error {
	msgCtx, cancel := c.messagesContext(ctx)
	defer cancel()

	var errs []error
	for _, record := range event.Records {
		recordCtx := context.WithValue(msgCtx, snsMessageKey{}, record.SNS)
		if err := c.process(ctx, recordCtx, record.SNS.TopicArn, c.brokerMessageFromSNS(record.SNS)); err != nil {
			errs = append(errs, fmt.Errorf("message %q: %w", record.SNS.MessageID, err))
		}
	}

	return errors.Join(errs...)
}

func sqsFailures(records []events.SQSMessage) []events.SQSBatchItemFailure {
	failures := make([]events.SQSBatchItemFailure, len(records))
	for i, record := range records {
		failures[i].ItemIdentifier = record.MessageId
	}
	return failures
}

func (c *Controller) messagesContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, exists := ctx.Deadline()
	if !exists {
		return context.WithCancel(ctx)
	}

	margin := min(c.deadlineMargin, time.Until(deadline)/2)
	return context.WithDeadline(ctx, deadline.Add(-margin))
}

// process transmits a message to its subscription and waits for the end of its
// processing. If the processing ignores the expiration of msgCtx, it waits until
// the end of ctx: returning earlier would let it leak in the next invocation.
func (c *Controller) process(ctx, msgCtx context.Context, arn string, bm extensions.BrokerMessage) error {
	channel := c.channelFromARN(arn)

	err := msgCtx.Err()
	if err == nil {
		ack := &acknowledgment{finished: make(chan struct{})}
		err = c.transmit(channel, extensions.NewAcknowledgeableBrokerMessage(bm, ack).WithContext(msgCtx))
		if err == nil {
			err = ack.wait(ctx)
		}
	}

	if err != nil {
		c.logger.Error(msgCtx, fmt.Sprintf("message from %q failed: %s", arn, err.Error()),
			extensions.LogInfo{Key: "channel", Value: channel})
	}
	return err
}

func (c *Controller) transmit(channel string, msg extensions.AcknowledgeableBrokerMessage) error {
	// Hold the lock to avoid the subscription being closed while transmitting
	c.subscriptionsMutex.RLock()
	defer c.subscriptionsMutex.RUnlock()

	sub, exists := c.subscriptions[channel]
	if !exists {
		return fmt.Errorf("%w: %q", ErrNoSubscription, channel)
	}

	sub.TransmitReceivedMessage(msg)
	return nil
}

var (
	_ extensions.BrokerAcknowledgment  = (*acknowledgment)(nil)
	_ extensions.BrokerMessageFinisher = (*acknowledgment)(nil)
)

type acknowledgment struct {
	acked      atomic.Bool
	finishOnce sync.Once
	finished   chan struct{}
}

// AckMessage acknowledges the message.
func (a *acknowledgment) AckMessage() {
	a.acked.Store(true)
}

// NakMessage does nothing, as a message that is not acknowledged is a failure.
func (a *acknowledgment) NakMessage() {}

// MessageFinished ends the wait for the message. An acknowledgment does not end
// it, as Lambda could then freeze the process while middlewares are still running.
func (a *acknowledgment) MessageFinished() {
	a.finishOnce.Do(func() { close(a.finished) })
}

func (a *acknowledgment) wait(ctx context.Context) error {
	select {
	case <-a.finished:
	case <-ctx.Done():
		return ctx.Err()
	}

	if !a.acked.Load() {
		return ErrMessageNotAcknowledged
	}
	return nil
}
