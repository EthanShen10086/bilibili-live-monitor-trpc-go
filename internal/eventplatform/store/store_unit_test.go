package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "modernc.org/sqlite"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/eventplatform/domain"
)

type fakeResult struct {
	rows int64
	err  error
}

func (f fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (f fakeResult) RowsAffected() (int64, error) { return f.rows, f.err }

func TestClassifyAndAffected(t *testing.T) {
	if !errors.Is(classify(&pgconn.PgError{Code: "23505"}), domain.ErrConflict) {
		t.Fatal("23505 should map to ErrConflict")
	}
	for _, code := range []string{"23503", "23514", "22P02"} {
		if !errors.Is(classify(&pgconn.PgError{Code: code}), domain.ErrInvalid) {
			t.Fatalf("%s should map to ErrInvalid", code)
		}
	}
	if !errors.Is(classify(sql.ErrNoRows), domain.ErrNotFound) {
		t.Fatal("ErrNoRows should map to ErrNotFound")
	}
	other := errors.New("other")
	if !errors.Is(classify(other), other) {
		t.Fatal("unknown error should pass through")
	}

	if err := affected(fakeResult{rows: 1}, nil); err != nil {
		t.Fatalf("expected nil for 1 row, got %v", err)
	}
	if !errors.Is(affected(fakeResult{rows: 0}, nil), domain.ErrConflict) {
		t.Fatal("expected ErrConflict for 0 rows")
	}
	if affected(fakeResult{err: errors.New("rows err")}, nil) == nil {
		t.Fatal("expected error from RowsAffected")
	}
	if !errors.Is(affected(nil, sql.ErrNoRows), domain.ErrNotFound) {
		t.Fatal("expected classified error")
	}
}

func TestOpenUnreachableFailsCleanly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := Open(ctx, "postgres://user:pass@127.0.0.1:1/db?connect_timeout=1", nil); err == nil {
		t.Fatal("expected error connecting to unreachable postgres")
	}
}

func TestTransactionCheckSchemaAndCloseWithSQLite(t *testing.T) {
	raw, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{SQL: raw}
	defer db.Close()
	ctx := context.Background()

	// CheckSchema fails when ep_migrations table does not exist
	if err := db.CheckSchema(ctx); err == nil {
		t.Fatal("expected CheckSchema error without table")
	}

	// Create ep_migrations and populate valid checksums via transaction()
	if err := transaction(ctx, db.SQL, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TABLE ep_migrations(version integer PRIMARY KEY, checksum text NOT NULL)"); err != nil {
			return err
		}
		for i, sqlText := range migrations {
			sum := fmt.Sprintf("%x", sha256.Sum256([]byte(sqlText)))
			if _, err := tx.ExecContext(ctx, "INSERT INTO ep_migrations(version, checksum) VALUES($1, $2)", i+1, sum); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("transaction commit failed: %v", err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatalf("CheckSchema should pass with valid checksums: %v", err)
	}

	// Tampered checksum fails CheckSchema
	if _, err := db.SQL.ExecContext(ctx, "UPDATE ep_migrations SET checksum='bad' WHERE version=1"); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err == nil {
		t.Fatal("expected CheckSchema error for tampered checksum")
	}

	// Transaction rollback on error
	if err := transaction(ctx, db.SQL, func(_ *sql.Tx) error {
		return sql.ErrNoRows
	}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
