package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, connString string) (*Store, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, err
	}
	// ping to fail fast if we fail to connect to Postgres
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func splitPath(path string) (string, string, error) {
	collection, rkey, ok := strings.Cut(path, "/")
	if !ok || collection == "" || rkey == "" {
		return "", "", fmt.Errorf("bad record path %q", path)
	}
	return collection, rkey, nil
}

// UpsertRecord inserts the record, or overwrites it if it already exists.
func (s *Store) UpsertRecord(ctx context.Context, did, path, cid, recordJSON, rev string) error {
	collection, rkey, err := splitPath(path)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO records (did, collection, rkey, cid, record, rev)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6)
		ON CONFLICT (did, collection, rkey) DO UPDATE
		SET cid = EXCLUDED.cid,
		    record = EXCLUDED.record,
		    rev = EXCLUDED.rev,
		    indexed_at = now()
		WHERE records.rev <= EXCLUDED.rev`,
		did, collection, rkey, cid, recordJSON, rev)
	return err
}

func (s *Store) DeleteRecord(ctx context.Context, did, path string) error {
	collection, rkey, err := splitPath(path)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx,
		`DELETE FROM records WHERE did = $1 AND collection = $2 AND rkey = $3`,
		did, collection, rkey)
	return err
}

// Note: a row with a newer rev should not be pruned because it maybe just hasn't been tracked yet.
func (s *Store) PruneRecords(ctx context.Context, did string, keep []string, maxRev string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM records
		WHERE did = $1
		  AND rev <= $3
		  AND (collection || '/' || rkey) <> ALL($2::text[])`,
		did, keep, maxRev)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}