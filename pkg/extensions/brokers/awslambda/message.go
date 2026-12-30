package awslambda

import (
	"encoding/base64"
	"encoding/json"

	"github.com/aws/aws-lambda-go/events"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
)

const (
	headerDetailType = "detail-type"
	headerSource     = "source"

	attributeTypeBinary = "Binary"
)

func (c *Controller) brokerMessageFromSQS(record events.SQSMessage) extensions.BrokerMessage {
	bm := extensions.BrokerMessage{
		Headers: make(map[string][]byte, len(record.MessageAttributes)),
		Payload: []byte(record.Body),
	}
	for name, attribute := range record.MessageAttributes {
		if attribute.StringValue != nil {
			bm.Headers[name] = []byte(*attribute.StringValue)
		} else {
			bm.Headers[name] = attribute.BinaryValue
		}
	}

	if c.unwrapEnvelopes {
		unwrapSNS(&bm)
		unwrapEventBridge(&bm)
	}

	return bm
}

func (c *Controller) brokerMessageFromSNS(entity events.SNSEntity) extensions.BrokerMessage {
	bm := extensions.BrokerMessage{
		Headers: make(map[string][]byte, len(entity.MessageAttributes)),
		Payload: []byte(entity.Message),
	}
	setHeadersFromSNSAttributes(&bm, entity.MessageAttributes)

	if c.unwrapEnvelopes {
		unwrapEventBridge(&bm)
	}

	return bm
}

func unwrapSNS(bm *extensions.BrokerMessage) {
	var envelope struct {
		Type              string
		TopicArn          string
		MessageID         string `json:"MessageId"`
		Message           *string
		MessageAttributes map[string]any
	}
	if err := json.Unmarshal(bm.Payload, &envelope); err != nil {
		return
	}
	if envelope.Type != "Notification" || envelope.TopicArn == "" || envelope.MessageID == "" || envelope.Message == nil {
		return
	}

	bm.Payload = []byte(*envelope.Message)
	setHeadersFromSNSAttributes(bm, envelope.MessageAttributes)
}

func setHeadersFromSNSAttributes(bm *extensions.BrokerMessage, attributes map[string]any) {
	for name, attribute := range attributes {
		fields, ok := attribute.(map[string]any)
		if !ok {
			continue
		}
		value, ok := fields["Value"].(string)
		if !ok {
			continue
		}

		bm.Headers[name] = []byte(value)
		if fields["Type"] == attributeTypeBinary {
			if decoded, err := base64.StdEncoding.DecodeString(value); err == nil {
				bm.Headers[name] = decoded
			}
		}
	}
}

func unwrapEventBridge(bm *extensions.BrokerMessage) {
	var envelope struct {
		Version    string          `json:"version"`
		ID         string          `json:"id"`
		DetailType string          `json:"detail-type"`
		Source     string          `json:"source"`
		Account    string          `json:"account"`
		Time       string          `json:"time"`
		Region     string          `json:"region"`
		Detail     json.RawMessage `json:"detail"`
	}
	if err := json.Unmarshal(bm.Payload, &envelope); err != nil {
		return
	}

	required := []string{envelope.Version, envelope.ID, envelope.DetailType, envelope.Source, envelope.Account}
	for _, field := range required {
		if field == "" {
			return
		}
	}
	if !isJSONObject(envelope.Detail) {
		return
	}

	bm.Payload = envelope.Detail
	for name, value := range map[string]string{
		headerDetailType: envelope.DetailType,
		headerSource:     envelope.Source,
		"id":             envelope.ID,
		"time":           envelope.Time,
		"account":        envelope.Account,
		"region":         envelope.Region,
	} {
		bm.Headers[name] = []byte(value)
	}
}

func isJSONObject(data []byte) bool {
	var object map[string]json.RawMessage
	return json.Unmarshal(data, &object) == nil && object != nil
}
