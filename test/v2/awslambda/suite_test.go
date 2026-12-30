//go:generate go run ../../../cmd/asyncapi-codegen -g application,types -p awslambda -i ./asyncapi.yaml -o ./asyncapi.gen.go

package awslambda

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions/brokers/awslambda"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ctxKey struct{}

func TestSQS(t *testing.T) {
	broker, err := awslambda.NewController()
	require.NoError(t, err)
	app, err := NewAppController(broker)
	require.NoError(t, err)
	defer app.Close(context.Background())

	var ids []string
	require.NoError(t, app.SubscribeOrders(context.Background(), func(ctx context.Context, msg OrdersMessage) error {
		assert.Equal(t, "request", ctx.Value(ctxKey{}))
		ids = append(ids, msg.Payload.Id)
		if msg.Payload.Id == "2" {
			return errors.New("failed")
		}
		return nil
	}))

	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), ctxKey{}, "request"), 5*time.Second)
	defer cancel()

	const arn = "arn:aws:sqs:eu-west-1:123456789012:orders"
	response, err := broker.HandleSQS(ctx, events.SQSEvent{Records: []events.SQSMessage{
		{MessageId: "a", EventSourceARN: arn, Body: `{"id":"1"}`},
		{MessageId: "b", EventSourceARN: arn, Body: `{"id":"2"}`},
		{MessageId: "c", EventSourceARN: arn, Body: `not JSON`},
	}})
	require.NoError(t, err)
	assert.Equal(t, []string{"1", "2"}, ids)
	assert.Equal(t, []events.SQSBatchItemFailure{{ItemIdentifier: "b"}, {ItemIdentifier: "c"}}, response.BatchItemFailures)
}
