package db

import (
	"context"
	"time"

	apperrors "bnpl/pkg/errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	URL               string
	MaxConns          int32
	MinConns          int32
	MaxConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration
}

type Client struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.URL == "" {
		return nil, apperrors.Validation("database URL is required")
	}

	poolConfig, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, apperrors.Wrap(err, apperrors.CodeValidation, "invalid database configuration")
	}

	if cfg.MaxConns > 0 {
		poolConfig.MaxConns = cfg.MaxConns
	}
	if cfg.MinConns > 0 {
		poolConfig.MinConns = cfg.MinConns
	}
	if cfg.MaxConnLifetime > 0 {
		poolConfig.MaxConnLifetime = cfg.MaxConnLifetime
	}
	if cfg.MaxConnIdleTime > 0 {
		poolConfig.MaxConnIdleTime = cfg.MaxConnIdleTime
	}
	if cfg.HealthCheckPeriod > 0 {
		poolConfig.HealthCheckPeriod = cfg.HealthCheckPeriod
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to create postgres pool")
	}

	return &Client{pool: pool}, nil
}

func (c *Client) Pool() *pgxpool.Pool {
	if c == nil {
		return nil
	}

	return c.pool
}

func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.pool == nil {
		return apperrors.Internal("database client is not initialized")
	}
	if err := c.pool.Ping(ctx); err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "postgres ping failed")
	}

	return nil
}

func (c *Client) Close() {
	if c == nil || c.pool == nil {
		return
	}

	c.pool.Close()
}
