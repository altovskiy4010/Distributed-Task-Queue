package database

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPostgresPool(ctx context.Context, dns string, maxConns, minConns *int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dns)

	if err != nil {
		return nil, err
	}

	cfg.MaxConns = 10
	cfg.MinConns = 2

	if maxConns != nil {
		cfg.MaxConns = *maxConns
	}

	if minConns != nil {
		cfg.MinConns = *minConns
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)

	if err != nil {
		return nil, err
	}

	return pool, nil
}
