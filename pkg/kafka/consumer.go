package kafka

import (
	"context"
	"errors"
	"time"

	apperrors "bnpl/pkg/errors"

	segmentio "github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type Reader interface {
	FetchMessage(ctx context.Context) (segmentio.Message, error)
	CommitMessages(ctx context.Context, msgs ...segmentio.Message) error
	Close() error
}

type Handler func(ctx context.Context, message ConsumedMessage) error

type ConsumedMessage struct {
	Topic     string
	Key       string
	Value     []byte
	Headers   map[string]string
	Partition int
	Offset    int64
	Time      time.Time
}

type Consumer struct {
	reader Reader
	dlq    *DLQPublisher
	cfg    ConsumerConfig
	logger *zap.Logger
}

func NewConsumer(cfg ConsumerConfig, log *zap.Logger, dlqProducer *Producer) (*Consumer, error) {
	cfg = cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = zap.NewNop()
	}

	reader := segmentio.NewReader(segmentio.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		Topic:          cfg.Topic,
		MinBytes:       cfg.MinBytes,
		MaxBytes:       cfg.MaxBytes,
		MaxWait:        cfg.ReadTimeout,
		CommitInterval: cfg.CommitInterval,
		StartOffset:    cfg.StartOffset,
	})

	return &Consumer{
		reader: reader,
		dlq:    NewDLQPublisher(dlqProducer, cfg.DLQPrefix),
		cfg:    cfg,
		logger: log,
	}, nil
}

func NewConsumerWithReader(cfg ConsumerConfig, reader Reader, log *zap.Logger, dlq *DLQPublisher) (*Consumer, error) {
	cfg = cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if reader == nil {
		return nil, apperrors.Internal("kafka reader is required")
	}
	if log == nil {
		log = zap.NewNop()
	}
	if dlq == nil {
		dlq = NewDLQPublisher(nil, cfg.DLQPrefix)
	}

	return &Consumer{
		reader: reader,
		dlq:    dlq,
		cfg:    cfg,
		logger: log,
	}, nil
}

func (c *Consumer) Consume(ctx context.Context, handler Handler) error {
	if c == nil || c.reader == nil {
		return apperrors.Internal("kafka consumer is not initialized")
	}
	if handler == nil {
		return apperrors.Internal("kafka handler is required")
	}

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			switch {
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), ctx.Err() != nil:
				return nil
			default:
				return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to fetch kafka message")
			}
		}

		consumed := fromKafkaMessage(msg)
		if err := c.process(ctx, consumed, handler); err != nil {
			return err
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to commit kafka message")
		}
	}
}

func (c *Consumer) process(ctx context.Context, message ConsumedMessage, handler Handler) error {
	var lastErr error
	lastAttempt := 0
	for attempt := 1; attempt <= c.cfg.MaxAttempts; attempt++ {
		lastAttempt = attempt
		if err := handler(ctx, message); err == nil {
			return nil
		} else {
			lastErr = err
			if !apperrors.IsRetryable(err) || attempt == c.cfg.MaxAttempts {
				break
			}

			c.logger.Warn("kafka handler retry",
				zap.String("topic", message.Topic),
				zap.String("key", message.Key),
				zap.Int("attempt", attempt),
				zap.Error(err),
			)

			timer := time.NewTimer(c.cfg.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}

	c.logger.Error("kafka handler failed",
		zap.String("topic", message.Topic),
		zap.String("key", message.Key),
		zap.Error(lastErr),
	)

	if err := c.dlq.Publish(ctx, message.Topic, message, lastErr, lastAttempt); err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to publish kafka message to DLQ")
	}

	return nil
}

func (c *Consumer) Close() error {
	if c == nil || c.reader == nil {
		return nil
	}

	return c.reader.Close()
}

func fromKafkaMessage(msg segmentio.Message) ConsumedMessage {
	return ConsumedMessage{
		Topic:     msg.Topic,
		Key:       string(msg.Key),
		Value:     append([]byte(nil), msg.Value...),
		Headers:   fromKafkaHeaders(msg.Headers),
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Time:      msg.Time,
	}
}

func fromKafkaHeaders(headers []segmentio.Header) map[string]string {
	if len(headers) == 0 {
		return nil
	}

	result := make(map[string]string, len(headers))
	for _, header := range headers {
		result[header.Key] = string(header.Value)
	}

	return result
}
