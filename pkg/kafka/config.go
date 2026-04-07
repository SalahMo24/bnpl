package kafka

import (
	"strings"
	"time"

	apperrors "bnpl/pkg/errors"

	segmentio "github.com/segmentio/kafka-go"
)

const (
	defaultDialTimeout    = 10 * time.Second
	defaultReadTimeout    = 10 * time.Second
	defaultWriteTimeout   = 10 * time.Second
	defaultRetryBackoff   = 500 * time.Millisecond
	defaultCommitInterval = time.Second
	defaultMaxAttempts    = 3
	defaultMinBytes       = 1
	defaultMaxBytes       = 10e6
	defaultDLQPrefix      = "dlq."
)

type BaseConfig struct {
	Brokers      []string
	ClientID     string
	DialTimeout  time.Duration
	RetryBackoff time.Duration
	MaxAttempts  int
	DLQPrefix    string
}

type ProducerConfig struct {
	BaseConfig
	Balancer     segmentio.Balancer
	BatchTimeout time.Duration
	WriteTimeout time.Duration
	RequiredAcks segmentio.RequiredAcks
}

type ConsumerConfig struct {
	BaseConfig
	Topic          string
	GroupID        string
	MinBytes       int
	MaxBytes       int
	ReadTimeout    time.Duration
	CommitInterval time.Duration
	StartOffset    int64
}

func (c BaseConfig) normalized() BaseConfig {
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = defaultRetryBackoff
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = defaultMaxAttempts
	}
	if strings.TrimSpace(c.DLQPrefix) == "" {
		c.DLQPrefix = defaultDLQPrefix
	}

	return c
}

func (c BaseConfig) validate() error {
	if len(c.Brokers) == 0 {
		return apperrors.Validation("at least one kafka broker is required")
	}

	return nil
}

func (c ProducerConfig) Normalize() ProducerConfig {
	c.BaseConfig = c.BaseConfig.normalized()
	if c.Balancer == nil {
		c.Balancer = &segmentio.LeastBytes{}
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = defaultWriteTimeout
	}

	return c
}

func (c ProducerConfig) Validate() error {
	return c.BaseConfig.validate()
}

func (c ConsumerConfig) Normalize() ConsumerConfig {
	c.BaseConfig = c.BaseConfig.normalized()
	if c.MinBytes <= 0 {
		c.MinBytes = defaultMinBytes
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = defaultMaxBytes
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = defaultReadTimeout
	}
	if c.CommitInterval <= 0 {
		c.CommitInterval = defaultCommitInterval
	}
	if c.StartOffset == 0 {
		c.StartOffset = segmentio.FirstOffset
	}

	return c
}

func (c ConsumerConfig) Validate() error {
	if err := c.BaseConfig.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Topic) == "" {
		return apperrors.Validation("kafka topic is required")
	}
	if strings.TrimSpace(c.GroupID) == "" {
		return apperrors.Validation("kafka consumer group is required")
	}

	return nil
}
