package main

import (
	"context"
	"database/sql"
	"log/slog"

	"github.com/doug-martin/goqu/v9"
	_ "github.com/lib/pq"
)

type DB struct {
	SQL  *sql.DB
	Goqu *goqu.Database
}

func New(ctx context.Context, dsn string, logger *slog.Logger) (*DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		logger.Error("failed to open DB", slog.String("err", err.Error()))
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		logger.Error("failed to ping DB", slog.String("err", err.Error()))
		return nil, err
	}
	gdb := goqu.New("postgres", db)
	return &DB{SQL: db, Goqu: gdb}, nil
}

func (d *DB) Migrate(ctx context.Context, logger *slog.Logger) error {
	_, err := d.SQL.ExecContext(ctx, `
		-- Drop tables if they exist
		DROP TABLE IF EXISTS outbox;
		DROP TABLE IF EXISTS organization;
		
		-- Create outbox table (exact schema from oagudo/outbox example)
		CREATE TABLE IF NOT EXISTS outbox (
			id UUID PRIMARY KEY,
			created_at TIMESTAMP WITH TIME ZONE NOT NULL,
			scheduled_at TIMESTAMP WITH TIME ZONE NOT NULL,
			metadata BYTEA,
			payload BYTEA NOT NULL,
			times_attempted INTEGER NOT NULL
		);
		
		-- Create indexes as recommended by the outbox library
		CREATE INDEX IF NOT EXISTS idx_outbox_created_at ON outbox(created_at);
		CREATE INDEX IF NOT EXISTS idx_outbox_scheduled_at ON outbox(scheduled_at);
		
		-- Create business entity table (similar to their entity table)
		CREATE TABLE IF NOT EXISTS organization (
			id UUID PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			user_id INTEGER NOT NULL,
			created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
		);
	`)
	if err != nil {
		logger.Error("migration failed", slog.String("err", err.Error()))
		return err
	}
	logger.Info("migration succeeded")
	return nil
}
