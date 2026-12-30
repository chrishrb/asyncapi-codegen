//go:generate go run ../../../cmd/asyncapi-codegen -g application,types -p awslambda -i ./asyncapi.yaml -o ./asyncapi.gen.go

package awslambda

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions/brokers/awslambda"
	"github.com/stretchr/testify/suite"
)

type ctxKey struct{}

type fakeEventBridge struct {
	inputs []*eventbridge.PutEventsInput
}

func (f *fakeEventBridge) PutEvents(
	_ context.Context, input *eventbridge.PutEventsInput, _ ...func(*eventbridge.Options),
) (*eventbridge.PutEventsOutput, error) {
	f.inputs = append(f.inputs, input)
	return &eventbridge.PutEventsOutput{}, nil
}

func TestSuite(t *testing.T) {
	suite.Run(t, new(Suite))
}

type Suite struct {
	suite.Suite
	eventBridge *fakeEventBridge
	broker      *awslambda.Controller
	app         *AppController
	ctx         context.Context //nolint:containedctx
}

func (suite *Suite) SetupTest() {
	suite.setup()
}

func (suite *Suite) setup(options ...ControllerOption) {
	var err error

	suite.eventBridge = &fakeEventBridge{}
	suite.broker, err = awslambda.NewController(
		awslambda.WithPublisher(awslambda.EventBridge(suite.eventBridge, "my-bus", "my.service")))
	suite.Require().NoError(err)

	suite.app, err = NewAppController(suite.broker, options...)
	suite.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	suite.ctx = context.WithValue(ctx, ctxKey{}, "request")
	suite.T().Cleanup(cancel)
}

func (suite *Suite) TearDownTest() {
	suite.app.Close(context.Background())
}

// handle sends the bodies to the queue and returns the ones that failed.
func (suite *Suite) handle(queue string, bodies ...string) []string {
	var event events.SQSEvent
	for _, body := range bodies {
		event.Records = append(event.Records, events.SQSMessage{
			MessageId: body, Body: body, EventSourceARN: "arn:aws:sqs:eu-west-1:123456789012:" + queue,
		})
	}

	response, err := suite.broker.HandleSQS(suite.ctx, event)
	suite.Require().NoError(err)

	failed := []string{}
	for _, failure := range response.BatchItemFailures {
		failed = append(failed, failure.ItemIdentifier)
	}
	return failed
}

func (suite *Suite) TestPublishFromReception() {
	err := suite.app.SubscribeToReceiveOrderOperation(suite.ctx,
		func(ctx context.Context, msg OrderMessageFromOrdersChannel) error {
			suite.Equal("request", ctx.Value(ctxKey{}))
			_, hasDeadline := ctx.Deadline()
			suite.True(hasDeadline)
			record, ok := awslambda.SQSMessageFromContext(ctx)
			suite.True(ok)
			suite.Equal(`{"id":"1"}`, record.MessageId)

			invoice := NewInvoiceMessageFromInvoicesChannel()
			invoice.Payload.OrderId = msg.Payload.Id
			return suite.app.SendAsSendInvoiceOperation(ctx, invoice)
		})
	suite.Require().NoError(err)

	suite.Empty(suite.handle("orders", `{"id":"1"}`))
	suite.Require().Len(suite.eventBridge.inputs, 1)
	entry := suite.eventBridge.inputs[0].Entries[0]
	suite.Equal("invoices", *entry.DetailType)
	suite.JSONEq(`{"orderId":"1"}`, *entry.Detail)
}

func (suite *Suite) TestCallbackError() {
	err := suite.app.SubscribeToReceiveOrderOperation(suite.ctx,
		func(_ context.Context, msg OrderMessageFromOrdersChannel) error {
			if msg.Payload.Id == "1" {
				return errors.New("failed")
			}
			return nil
		})
	suite.Require().NoError(err)

	suite.Equal([]string{`{"id":"1"}`}, suite.handle("orders", `{"id":"1"}`, `{"id":"2"}`))
}

func (suite *Suite) TestMiddlewareSwallowingError() {
	suite.setup(WithMiddlewares(
		func(ctx context.Context, _ *extensions.BrokerMessage, next extensions.NextMiddleware) error {
			_ = next(ctx)
			return nil
		}))
	err := suite.app.SubscribeToReceiveOrderOperation(suite.ctx,
		func(context.Context, OrderMessageFromOrdersChannel) error { return errors.New("failed") })
	suite.Require().NoError(err)

	suite.Equal([]string{`{"id":"1"}`}, suite.handle("orders", `{"id":"1"}`))
	suite.NoError(suite.ctx.Err())
}

func (suite *Suite) TestMultipleMessages() {
	var received []string
	suite.Require().NoError(suite.app.SubscribeToReceiveEventsOperationForCreated(suite.ctx,
		func(ctx context.Context, _ CreatedMessage) error {
			suite.Equal("request", ctx.Value(ctxKey{}))
			received = append(received, "created")
			return nil
		}))
	suite.Require().NoError(suite.app.SubscribeToReceiveEventsOperationForDeleted(suite.ctx,
		func(context.Context, DeletedMessage) error {
			received = append(received, "deleted")
			return nil
		}))

	failed := suite.handle("events", `{"event":"deleted"}`, `{"event":"unknown"}`, `{"event":"created"}`)
	suite.Equal([]string{`{"event":"unknown"}`}, failed)
	suite.Equal([]string{"deleted", "created"}, received)
}
