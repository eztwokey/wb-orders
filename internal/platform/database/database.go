package database

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	startupTimeout   = 5 * time.Minute
	pingTimeout      = 5 * time.Second
	initialRetryWait = time.Second
	maxRetryWait     = 5 * time.Second
)

func Open(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database config: %w", err)
	}
	config.MaxConns = 20
	config.MinConns = 2
	config.MaxConnLifetime = time.Hour
	config.MaxConnIdleTime = 15 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create database pool: %w", err)
	}

	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := waitForPing(startupCtx, pool.Ping, initialRetryWait, maxRetryWait); err != nil {
		pool.Close()
		return nil, fmt.Errorf("wait for database: %w", err)
	}
	return pool, nil
}

func waitForPing(
	ctx context.Context,
	ping func(context.Context) error,
	initialWait time.Duration,
	maxWait time.Duration,
) error {
	wait := initialWait
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		err := ping(pingCtx)
		cancel()
		if err == nil {
			return nil
		}

		slog.Warn("database is not ready", "attempt", attempt, "retry_in", wait, "error", err)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w (last ping: %v)", ctx.Err(), err)
		case <-timer.C:
		}

		wait = min(wait*2, maxWait)
	}
}
