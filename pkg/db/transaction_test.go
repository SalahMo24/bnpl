package db

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestInTxCommitOnSuccess(t *testing.T) {
	tx := &mockTx{}
	beginner := mockBeginner{tx: tx}

	err := InTx(context.Background(), beginner, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return nil
	})
	if err != nil {
		t.Fatalf("InTx() error = %v", err)
	}
	if !tx.commitCalled {
		t.Fatal("expected commit to be called")
	}
	if tx.rollbackCalled {
		t.Fatal("did not expect rollback to be called")
	}
}

func TestInTxRollbackOnFailure(t *testing.T) {
	tx := &mockTx{}
	beginner := mockBeginner{tx: tx}

	err := InTx(context.Background(), beginner, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return errors.New("boom")
	})
	if err == nil {
		t.Fatal("InTx() error = nil, want error")
	}
	if tx.commitCalled {
		t.Fatal("did not expect commit to be called")
	}
	if !tx.rollbackCalled {
		t.Fatal("expected rollback to be called")
	}
}

type mockBeginner struct {
	tx  pgx.Tx
	err error
}

func (m mockBeginner) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return m.tx, m.err
}

type mockTx struct {
	commitCalled   bool
	rollbackCalled bool
}

func (m *mockTx) Begin(ctx context.Context) (pgx.Tx, error) {
	return m, nil
}

func (m *mockTx) Commit(ctx context.Context) error {
	m.commitCalled = true
	return nil
}

func (m *mockTx) Rollback(ctx context.Context) error {
	m.rollbackCalled = true
	return nil
}

func (m *mockTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func (m *mockTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return nil
}

func (m *mockTx) LargeObjects() pgx.LargeObjects {
	return pgx.LargeObjects{}
}

func (m *mockTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}

func (m *mockTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (m *mockTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return nil, nil
}

func (m *mockTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return nil
}

func (m *mockTx) Conn() *pgx.Conn {
	return nil
}
