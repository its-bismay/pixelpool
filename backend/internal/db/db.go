// Package db manages the PostgreSQL pool and versioned schema migrations.
package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Open validates the connection configuration and establishes a usable pool.
// Errors are deliberately sanitized because driver errors can contain secrets.
func Open(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, errors.New("invalid database connection configuration")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot create database connection pool")
	}
	if err := Health(ctx, pool); err != nil {
		pool.Close()
		return nil, errors.New("cannot connect to database")
	}
	return pool, nil
}

// Health verifies a round trip to the database, not merely pool existence.
func Health(ctx context.Context, pool *pgxpool.Pool) error {
	var one int
	if err := pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		return errors.New("database health check failed")
	}
	return nil
}
