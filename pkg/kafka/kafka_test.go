package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	apperrors "bnpl/pkg/errors"

	segmentio "github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

func TestProducerPublishRetries(t *testing.T) {
	writer := &fakeWriter{
		writeErrors: []error{errors.New("temporary broker error"), nil},
	}

	producer, err := NewProducerWithWriter(ProducerConfig{
		BaseConfig: BaseConfig{
			Brokers:      []string{"localhost:9092"},
			MaxAttempts:  3,
			RetryBackoff: time.Millisecond,
		},
	}, writer, zap.NewNop())
	if err != nil {
		t.Fatalf("NewProducerWithWriter() error = %v", err)
	}

	err = producer.Publish(context.Background(), PublishMessage{
		Topic:   "order.created",
		Key:     "order-1",
		Payload: map[string]string{"id": "order-1"},
	})
	if err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if writer.calls != 2 {
		t.Fatalf("writer calls = %d, want %d", writer.calls, 2)
	}
}

func TestConsumerProcessRetriesRetryableErrors(t *testing.T) {
	dlqWriter := &fakeWriter{}
	dlqProducer, err := NewProducerWithWriter(ProducerConfig{
		BaseConfig: BaseConfig{
			Brokers:      []string{"localhost:9092"},
			MaxAttempts:  1,
			RetryBackoff: time.Millisecond,
		},
	}, dlqWriter, zap.NewNop())
	if err != nil {
		t.Fatalf("NewProducerWithWriter() error = %v", err)
	}

	consumer, err := NewConsumerWithReader(ConsumerConfig{
		BaseConfig: BaseConfig{
			Brokers:      []string{"localhost:9092"},
			MaxAttempts:  3,
			RetryBackoff: time.Millisecond,
		},
		Topic:   "order.created",
		GroupID: "orders",
	}, &fakeReader{}, zap.NewNop(), NewDLQPublisher(dlqProducer, "dlq."))
	if err != nil {
		t.Fatalf("NewConsumerWithReader() error = %v", err)
	}

	attempts := 0
	err = consumer.process(context.Background(), ConsumedMessage{Topic: "order.created", Key: "order-1"}, func(ctx context.Context, message ConsumedMessage) error {
		attempts++
		if attempts < 3 {
			return apperrors.TransientDependency("temporary error")
		}

		return nil
	})
	if err != nil {
		t.Fatalf("process() error = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("handler attempts = %d, want %d", attempts, 3)
	}
	if dlqWriter.calls != 0 {
		t.Fatalf("dlq writes = %d, want %d", dlqWriter.calls, 0)
	}
}

func TestConsumerProcessPublishesToDLQOnPermanentFailure(t *testing.T) {
	dlqWriter := &fakeWriter{}
	dlqProducer, err := NewProducerWithWriter(ProducerConfig{
		BaseConfig: BaseConfig{
			Brokers:      []string{"localhost:9092"},
			MaxAttempts:  1,
			RetryBackoff: time.Millisecond,
		},
	}, dlqWriter, zap.NewNop())
	if err != nil {
		t.Fatalf("NewProducerWithWriter() error = %v", err)
	}

	consumer, err := NewConsumerWithReader(ConsumerConfig{
		BaseConfig: BaseConfig{
			Brokers:      []string{"localhost:9092"},
			MaxAttempts:  3,
			RetryBackoff: time.Millisecond,
		},
		Topic:   "payment.failed",
		GroupID: "payments",
	}, &fakeReader{}, zap.NewNop(), NewDLQPublisher(dlqProducer, "dlq."))
	if err != nil {
		t.Fatalf("NewConsumerWithReader() error = %v", err)
	}

	err = consumer.process(context.Background(), ConsumedMessage{
		Topic: "payment.failed",
		Key:   "payment-1",
		Value: []byte(`{"id":"payment-1"}`),
	}, func(ctx context.Context, message ConsumedMessage) error {
		return apperrors.Validation("invalid message")
	})
	if err != nil {
		t.Fatalf("process() error = %v", err)
	}
	if dlqWriter.calls != 1 {
		t.Fatalf("dlq writes = %d, want %d", dlqWriter.calls, 1)
	}
	if got := dlqWriter.messages[0].Topic; got != "dlq.payment.failed" {
		t.Fatalf("dlq topic = %q, want %q", got, "dlq.payment.failed")
	}
}

type fakeWriter struct {
	calls       int
	writeErrors []error
	messages    []segmentio.Message
}

func (f *fakeWriter) WriteMessages(ctx context.Context, msgs ...segmentio.Message) error {
	f.calls++
	f.messages = append(f.messages, msgs...)
	if len(f.writeErrors) == 0 {
		return nil
	}

	err := f.writeErrors[0]
	f.writeErrors = f.writeErrors[1:]
	return err
}

func (f *fakeWriter) Close() error {
	return nil
}

type fakeReader struct{}

func (f *fakeReader) FetchMessage(ctx context.Context) (segmentio.Message, error) {
	return segmentio.Message{}, context.Canceled
}

func (f *fakeReader) CommitMessages(ctx context.Context, msgs ...segmentio.Message) error {
	return nil
}

func (f *fakeReader) Close() error {
	return nil
}
