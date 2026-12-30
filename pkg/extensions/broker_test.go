package extensions

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
)

func TestBrokerSuite(t *testing.T) {
	suite.Run(t, new(BrokerSuite))
}

type BrokerSuite struct {
	suite.Suite
}

func (suite *BrokerSuite) TestIsUninitialized() {
	suite.Require().True(BrokerMessage{}.IsUninitialized())

	suite.Require().False(BrokerMessage{
		Headers: make(map[string][]byte),
	}.IsUninitialized())
}

type fakeAcknowledgment struct{}

func (fakeAcknowledgment) AckMessage() {}
func (fakeAcknowledgment) NakMessage() {}

type fakeFinisher struct {
	fakeAcknowledgment
	finished int
}

func (f *fakeFinisher) MessageFinished() { f.finished++ }

func (suite *BrokerSuite) TestMessageContext() {
	msg := NewAcknowledgeableBrokerMessage(BrokerMessage{}, fakeAcknowledgment{})
	suite.Require().Equal(context.Background(), msg.Context())

	ctx := context.WithValue(context.Background(), ContextKeyIsChannel, "channel")
	suite.Require().Equal(ctx, msg.WithContext(ctx).Context())
	suite.Require().Equal(context.Background(), msg.Context())
}

func (suite *BrokerSuite) TestMessageDone() {
	finisher := &fakeFinisher{}
	NewAcknowledgeableBrokerMessage(BrokerMessage{}, finisher).Done()
	suite.Require().Equal(1, finisher.finished)

	suite.Require().NotPanics(func() {
		NewAcknowledgeableBrokerMessage(BrokerMessage{}, fakeAcknowledgment{}).Done()
		AcknowledgeableBrokerMessage{}.Done()
	})
}
