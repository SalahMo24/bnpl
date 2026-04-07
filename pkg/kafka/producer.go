package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	apperrors "bnpl/pkg/errors"

	segmentio "github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type Writer interface {
	WriteMessages(ctx context.Context, msgs ...segmentio.Message) error
	Close() error
}

type PublishMessage struct {
	Topic   string
	Key     string
	Payload any
	Headers map[string]string
}

type Producer struct {
	writer Writer
	cfg    ProducerConfig
	logger *zap.Logger
}

func NewProducer(cfg ProducerConfig, log *zap.Logger) (*Producer, error) {
	cfg = cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = zap.NewNop()
	}

	writer := &segmentio.Writer{
		Addr:         segmentio.TCP(cfg.Brokers...),
		Balancer:     cfg.Balancer,
		BatchTimeout: cfg.BatchTimeout,
		WriteTimeout: cfg.WriteTimeout,
		RequiredAcks: cfg.RequiredAcks,
	}

	return &Producer{
		writer: writer,
		cfg:    cfg,
		logger: log,
	}, nil
}

func NewProducerWithWriter(cfg ProducerConfig, writer Writer, log *zap.Logger) (*Producer, error) {
	cfg = cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if writer == nil {
		return nil, apperrors.Internal("kafka writer is required")
	}
	if log == nil {
		log = zap.NewNop()
	}

	return &Producer{writer: writer, cfg: cfg, logger: log}, nil
}

func (p *Producer) Publish(ctx context.Context, msg PublishMessage) error {
	if p == nil || p.writer == nil {
		return apperrors.Internal("kafka producer is not initialized")
	}
	if msg.Topic == "" {
		return apperrors.Validation("kafka topic is required")
	}

	value, err := marshalPayload(msg.Payload)
	if err != nil {
		return err
	}

	kafkaMessage := segmentio.Message{
		Topic:   msg.Topic,
		Key:     []byte(msg.Key),
		Value:   value,
		Headers: toKafkaHeaders(msg.Headers),
		Time:    time.Now().UTC(),
	}

	var lastErr error
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		if err := p.writer.WriteMessages(ctx, kafkaMessage); err == nil {
			return nil
		} else {
			lastErr = err
			if !shouldRetry(ctx, err) || attempt == p.cfg.MaxAttempts {
				break
			}

			p.logger.Warn("kafka publish retry",
				zap.String("topic", msg.Topic),
				zap.Int("attempt", attempt),
				zap.Error(err),
			)

			timer := time.NewTimer(p.cfg.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}

	return apperrors.Wrap(lastErr, apperrors.CodeUnavailable, "failed to publish kafka message")
}

func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}

	return p.writer.Close()
}

func marshalPayload(payload any) ([]byte, error) {
	switch typed := payload.(type) {
	case nil:
		return nil, apperrors.Validation("kafka payload is required")
	case []byte:
		return typed, nil
	case json.RawMessage:
		return typed, nil
	default:
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, apperrors.Wrap(err, apperrors.CodeValidation, "failed to encode kafka payload")
		}

		return encoded, nil
	}
}

func toKafkaHeaders(headers map[string]string) []segmentio.Header {
	if len(headers) == 0 {
		return nil
	}

	result := make([]segmentio.Header, 0, len(headers))
	for key, value := range headers {
		result = append(result, segmentio.Header{Key: key, Value: []byte(value)})
	}

	return result
}

func shouldRetry(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if apperrors.IsRetryable(err) {
		return true
	}

	return true
}
