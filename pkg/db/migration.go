package db

import (
	"context"
	"fmt"
	"strings"

	apperrors "bnpl/pkg/errors"

	"github.com/jackc/pgx/v5/pgconn"
)

type Execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

type Migration struct {
	Name       string
	Statements []string
}

func DefaultMigrations(schema string) []Migration {
	schema = normalizeSchema(schema)

	return []Migration{
		{
			Name: "create_idempotency_keys",
			Statements: []string{
				fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s.idempotency_keys (
    key TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`, schema),
			},
		},
		{
			Name: "create_outbox_events",
			Statements: []string{
				fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s.outbox_events (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    event_key TEXT,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
)`, schema),
				fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_outbox_events_status_created_at ON %s.outbox_events (status, created_at)`, schema, schema),
			},
		},
	}
}

func RunMigrations(ctx context.Context, execer Execer, schema string, migrations []Migration) error {
	if execer == nil {
		return apperrors.Internal("migration executor is required")
	}

	schema = normalizeSchema(schema)
	if _, err := execer.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, schema)); err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to create schema")
	}
	if _, err := execer.Exec(ctx, fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s.schema_migrations (
    name TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`, schema)); err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to create schema_migrations table")
	}

	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := execer.Exec(ctx, statement); err != nil {
				return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to apply migration "+migration.Name)
			}
		}

		if _, err := execer.Exec(ctx,
			fmt.Sprintf(`INSERT INTO %s.schema_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`, schema),
			migration.Name,
		); err != nil {
			return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to record migration "+migration.Name)
		}
	}

	return nil
}

func normalizeSchema(schema string) string {
	schema = strings.TrimSpace(schema)
	if schema == "" {
		return "public"
	}

	return schema
}
