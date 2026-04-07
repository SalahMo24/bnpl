package db

import (
	"context"

	apperrors "bnpl/pkg/errors"

	"github.com/jackc/pgx/v5"
)

type Beginner interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

func InTx(ctx context.Context, beginner Beginner, txOptions pgx.TxOptions, fn func(pgx.Tx) error) (err error) {
	if beginner == nil {
		return apperrors.Internal("transaction beginner is required")
	}
	if fn == nil {
		return apperrors.Internal("transaction function is required")
	}

	tx, err := beginner.BeginTx(ctx, txOptions)
	if err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to begin transaction")
	}

	defer func() {
		if err == nil {
			return
		}
		_ = tx.Rollback(ctx)
	}()

	if err = fn(tx); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return apperrors.Wrap(err, apperrors.CodeUnavailable, "failed to commit transaction")
	}

	return nil
}
