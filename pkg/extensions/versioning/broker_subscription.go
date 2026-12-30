package versioning

import (
	"context"
	"fmt"
	"sync"

	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
)

type brokerSubscription struct {
	channel      string
	subscription extensions.BrokerChannelSubscription
	parent       *Wrapper

	versionsChannels map[string]versionSubcription
	versionsMutex    sync.Mutex
}

func newBrokerSubscription(
	channel string,
	sub extensions.BrokerChannelSubscription,
	parent *Wrapper,
) brokerSubscription {
	return brokerSubscription{
		channel:          channel,
		subscription:     sub,
		parent:           parent,
		versionsChannels: make(map[string]versionSubcription),
	}
}

func (bs *brokerSubscription) createVersionListener(ctx context.Context, version string) (versionSubcription, error) {
	// Lock the versions to avoid conflict
	bs.versionsMutex.Lock()
	defer bs.versionsMutex.Unlock()

	// Check if the version doesn't exist already
	_, exists := bs.versionsChannels[version]
	if exists {
		return versionSubcription{}, extensions.ErrAlreadySubscribedChannel
	}

	// Create the channels necessary
	cbv := newVersionSubscription(version, bs)
	bs.versionsChannels[version] = cbv
	defer cbv.launchListener(ctx)

	return cbv, nil
}

func (bs *brokerSubscription) removeVersionListener(ctx context.Context, vs *versionSubcription) {
	// Lock the versions to avoid conflict
	bs.versionsMutex.Lock()
	defer bs.versionsMutex.Unlock()

	// Remove the version from the channelsByBroker
	delete(bs.versionsChannels, vs.version)

	// Lock the channels to avoid conflict
	bs.parent.channelsMutex.Lock()
	defer bs.parent.channelsMutex.Unlock()

	// If there is still version channels, do nothing
	if len(bs.versionsChannels) > 0 {
		return
	}

	// Otherwise cancel the broker listener
	bs.subscription.Cancel(ctx)

	// Then delete the channelsByBroker from the Version Switch Wrapper
	delete(bs.parent.channels, bs.channel)
}

func (bs *brokerSubscription) launchListener(ctx context.Context) {
	go func() {
		for msg := range bs.subscription.MessagesChannel() {
			bs.dispatch(ctx, msg)
		}
	}()
}

func (bs *brokerSubscription) dispatch(ctx context.Context, msg extensions.AcknowledgeableBrokerMessage) {
	version := string(msg.Headers[bs.parent.versionHeaderKey])
	if version == "" {
		if bs.parent.defaultVersion == nil {
			bs.drop(bs.messageContext(ctx, msg), msg, "no version in the message and no default version")
			return
		}
		version = *bs.parent.defaultVersion
	}

	bs.versionsMutex.Lock()
	vc, exists := bs.versionsChannels[version]
	bs.versionsMutex.Unlock()
	if !exists {
		msgCtx := context.WithValue(bs.messageContext(ctx, msg), extensions.ContextKeyIsVersion, version)
		bs.drop(msgCtx, msg, fmt.Sprintf("version %q is not registered", version))
		return
	}

	vc.subscription.TransmitReceivedMessage(msg)
}

// messageContext does not keep the version of the subscription context: it is the
// one of the first subscriber, not the one of the message.
func (bs *brokerSubscription) messageContext(
	subscriptionCtx context.Context,
	msg extensions.AcknowledgeableBrokerMessage,
) context.Context {
	ctx := msg.Context()
	for _, key := range []extensions.ContextKey{
		extensions.ContextKeyIsProvider,
		extensions.ContextKeyIsChannel,
		extensions.ContextKeyIsDirection,
	} {
		ctx = context.WithValue(ctx, key, subscriptionCtx.Value(key))
	}
	return context.WithValue(ctx, extensions.ContextKeyIsBrokerMessage, msg)
}

func (bs *brokerSubscription) drop(ctx context.Context, msg extensions.AcknowledgeableBrokerMessage, reason string) {
	bs.parent.logger.Error(ctx, reason)
	msg.Done()
}
