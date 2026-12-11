package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zvillon/pulse-ingest/internal/ingest"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, dbURL *url.URL) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, dbURL.String())
	if err != nil {
		return nil, fmt.Errorf("Postgres pool creation: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("Postgres ping: %w", err)
	}

	return &PostgresStore{pool: pool}, nil
}

func (s *PostgresStore) Close() {
	s.pool.Close()
}

func (s *PostgresStore) InsertBatch(ctx context.Context, events []ingest.Event) error {
	rows := make([][]any, 0, len(events))

	for _, e := range events {
		var payloadBytes []byte
		if e.Payload != nil {
			var err error
			payloadBytes, err = json.Marshal(e.Payload)
			if err != nil {
				return fmt.Errorf("Marshal payload: %w", err)
			}
		}

		rows = append(rows, []any{
			e.Source,
			e.Type,
			payloadBytes,
			e.Timestamp,
		})
	}

	_, err := s.pool.CopyFrom(
		ctx,
		pgx.Identifier{"events"},
		[]string{"source", "type", "payload", "created_at"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return fmt.Errorf("Copyfrom events: %s", err)
	}

	return nil
}
