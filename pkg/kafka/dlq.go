package kafka

import (
	"context"
	"encoding/json"
	"time"
)

type DLQMessage struct {
	OriginalTopic string            `json:"original_topic"`
	Key           string            `json:"key,omitempty"`
	Payload       json.RawMessage   `json:"payload"`
	Headers       map[string]string `json:"headers,omitempty"`
	Error         string            `json:"error"`
	Attempt       int               `json:"attempt"`
	FailedAt      time.Time         `json:"failed_at"`
}

type DLQPublisher struct {
	producer *Producer
	prefix   string
}

func NewDLQPublisher(producer *Producer, prefix string) *DLQPublisher {
	if prefix == "" {
		prefix = defaultDLQPrefix
	}

	return &DLQPublisher{
		producer: producer,
		prefix:   prefix,
	}
}

func (d *DLQPublisher) Publish(ctx context.Context, originalTopic string, message ConsumedMessage, cause error, attempt int) error {
	if d == nil || d.producer == nil {
		return nil
	}

	return d.producer.Publish(ctx, PublishMessage{
		Topic: dlqTopic(d.prefix, originalTopic),
		Key:   message.Key,
		Payload: DLQMessage{
			OriginalTopic: originalTopic,
			Key:           message.Key,
			Payload:       append(json.RawMessage(nil), message.Value...),
			Headers:       message.Headers,
			Error:         cause.Error(),
			Attempt:       attempt,
			FailedAt:      time.Now().UTC(),
		},
		Headers: map[string]string{
			"source_topic": originalTopic,
		},
	})
}

func dlqTopic(prefix, topic string) string {
	if prefix == "" {
		prefix = defaultDLQPrefix
	}

	return prefix + topic
}
