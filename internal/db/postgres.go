// Package db configures PostgreSQL connections and query deadlines.
package db

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bezbayana777/trip_go/internal/infra/telemetry"
)

// WithQueryTimeout bounds database operations by the configured timeout.
func WithQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	queryTimeout, err := time.ParseDuration(os.Getenv("DATABASE_QUERY_TIMEOUT"))
	if err != nil || queryTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, queryTimeout)
}

// NewPool creates a PostgreSQL pool with configured connection timeouts.
func NewPool(ctx context.Context, tracers ...pgx.QueryTracer) (*pgxpool.Pool, error) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	connectTimeout, err := requiredDuration("DATABASE_CONNECT_TIMEOUT")
	if err != nil {
		return nil, err
	}
	_, err = requiredDuration("DATABASE_QUERY_TIMEOUT")
	if err != nil {
		return nil, err
	}

	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse DATABASE_URL: %w", err)
	}

	if maxConns := os.Getenv("DATABASE_MAX_CONNS"); maxConns != "" {
		v, err := strconv.ParseInt(maxConns, 10, 32)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid DATABASE_MAX_CONNS %q: must be a positive integer", maxConns)
		}
		config.MaxConns = int32(v)
	}

	if minConns := os.Getenv("DATABASE_MIN_CONNS"); minConns != "" {
		v, err := strconv.ParseInt(minConns, 10, 32)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("invalid DATABASE_MIN_CONNS %q: must be a non-negative integer", minConns)
		}
		config.MinConns = int32(v)
	}

	if config.MinConns > config.MaxConns {
		return nil, fmt.Errorf("DATABASE_MIN_CONNS (%d) must not exceed DATABASE_MAX_CONNS (%d)", config.MinConns, config.MaxConns)
	}

	if maxLifetime := os.Getenv("DATABASE_MAX_CONN_LIFETIME"); maxLifetime != "" {
		d, err := time.ParseDuration(maxLifetime)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("invalid DATABASE_MAX_CONN_LIFETIME %q: must be a positive duration", maxLifetime)
		}
		config.MaxConnLifetime = d
	}

	config.ConnConfig.ConnectTimeout = connectTimeout
	if len(tracers) > 0 {
		config.ConnConfig.Tracer = tracers[0]
	} else {
		config.ConnConfig.Tracer = telemetry.NewDBTracer()
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create pgxpool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database ping failed: %w", err)
	}

	return pool, nil
}

func requiredDuration(name string) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return 0, fmt.Errorf("%s is required", name)
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive duration", name, value)
	}
	return duration, nil
}
