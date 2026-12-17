package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type queuedEvent struct {
	Source  string
	EventID string
	Payload json.RawMessage
}

type queueStats struct {
	Pending          int64 `json:"pending"`
	OldestAgeSeconds int64 `json:"oldest_age_seconds"`
}

type spoolStore interface {
	enqueue(ctx context.Context, events []queuedEvent) (int, error)
	nextBatch(ctx context.Context, limit int) ([]queuedEvent, error)
	remove(ctx context.Context, events []queuedEvent) error
	purge(ctx context.Context, olderThan time.Time) (int64, error)
	loadState(ctx context.Context, source, name string) ([]byte, bool, error)
	saveState(ctx context.Context, source, name string, value []byte) error
	stats(ctx context.Context) (queueStats, error)
	close()
}

type pgSpool struct {
	pool *pgxpool.Pool
	dsn  string
}

const spoolSchemaSQL = `
CREATE SCHEMA IF NOT EXISTS emit;
CREATE TABLE IF NOT EXISTS emit.outbox (
  source text NOT NULL, event_id text NOT NULL, payload jsonb NOT NULL,
  created timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (source, event_id));
CREATE INDEX IF NOT EXISTS outbox_created ON emit.outbox (source, created);
CREATE INDEX IF NOT EXISTS outbox_created_all ON emit.outbox (created, event_id);
CREATE TABLE IF NOT EXISTS emit.emit_state (
  source text NOT NULL, name text NOT NULL, value bytea NOT NULL,
  updated timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (source, name));
CREATE OR REPLACE FUNCTION emit.notify_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('emit_outbox', '');
  RETURN NULL;
END;
$$;
DROP TRIGGER IF EXISTS trg_outbox_notify ON emit.outbox;
CREATE TRIGGER trg_outbox_notify AFTER INSERT ON emit.outbox FOR EACH STATEMENT EXECUTE FUNCTION emit.notify_outbox();
`

func openPGSpool(ctx context.Context, dsn string) (*pgSpool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 4
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = 2 * time.Minute
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		pool.Close()
		return nil, err
	}
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7243001)`); err == nil {
		_, err = tx.Exec(ctx, spoolSchemaSQL)
	}
	if err == nil {
		err = tx.Commit(ctx)
	} else {
		_ = tx.Rollback(ctx)
	}
	if err != nil {
		pool.Close()
		return nil, err
	}
	return &pgSpool{pool: pool, dsn: dsn}, nil
}

func (p *pgSpool) enqueue(ctx context.Context, events []queuedEvent) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	var b pgx.Batch
	for _, ev := range events {
		b.Queue(`INSERT INTO emit.outbox(source, event_id, payload) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			ev.Source, ev.EventID, []byte(ev.Payload))
	}
	br := p.pool.SendBatch(ctx, &b)
	defer br.Close()
	for range events {
		if _, err := br.Exec(); err != nil {
			return 0, err
		}
	}
	return len(events), nil
}

func (p *pgSpool) nextBatch(ctx context.Context, limit int) ([]queuedEvent, error) {
	rows, err := p.pool.Query(ctx, `SELECT source, event_id, payload FROM emit.outbox ORDER BY created, event_id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []queuedEvent
	for rows.Next() {
		var ev queuedEvent
		var raw []byte
		if err := rows.Scan(&ev.Source, &ev.EventID, &raw); err != nil {
			return nil, err
		}
		ev.Payload = json.RawMessage(raw)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (p *pgSpool) remove(ctx context.Context, events []queuedEvent) error {
	if len(events) == 0 {
		return nil
	}
	sources := make([]string, len(events))
	ids := make([]string, len(events))
	for i, ev := range events {
		sources[i] = ev.Source
		ids[i] = ev.EventID
	}
	_, err := p.pool.Exec(ctx, `DELETE FROM emit.outbox o USING unnest($1::text[], $2::text[]) AS k(source, event_id)
		WHERE o.source = k.source AND o.event_id = k.event_id`, sources, ids)
	return err
}

func (p *pgSpool) purge(ctx context.Context, olderThan time.Time) (int64, error) {
	tag, err := p.pool.Exec(ctx, `DELETE FROM emit.outbox WHERE created < $1`, olderThan)
	return tag.RowsAffected(), err
}

func (p *pgSpool) loadState(ctx context.Context, source, name string) ([]byte, bool, error) {
	var v []byte
	err := p.pool.QueryRow(ctx, `SELECT value FROM emit.emit_state WHERE source = $1 AND name = $2`, source, name).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	return v, err == nil, err
}

func (p *pgSpool) saveState(ctx context.Context, source, name string, value []byte) error {
	_, err := p.pool.Exec(ctx, `INSERT INTO emit.emit_state(source, name, value) VALUES ($1, $2, $3)
		ON CONFLICT (source, name) DO UPDATE SET value = EXCLUDED.value, updated = now()`, source, name, value)
	return err
}

func (p *pgSpool) stats(ctx context.Context) (queueStats, error) {
	var st queueStats
	err := p.pool.QueryRow(ctx, `SELECT COUNT(*), COALESCE(GREATEST(0, EXTRACT(EPOCH FROM now() - MIN(created))::bigint), 0) FROM emit.outbox`).
		Scan(&st.Pending, &st.OldestAgeSeconds)
	return st, err
}

func (p *pgSpool) close() { p.pool.Close() }

// listenLoop keeps one lightweight LISTEN connection to wake the drainer when external
// transactions (such as EnqueueTx) insert into emit.outbox.
func (p *pgSpool) listenLoop(ctx context.Context, wake func()) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := p.listenOnce(ctx, wake)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			// Reconnect with bounded backoff; the 5-minute safety sweep still drains while disconnected.
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 30*time.Second)
		} else {
			backoff = time.Second
		}
	}
}

func (p *pgSpool) listenOnce(ctx context.Context, wake func()) error {
	conn, err := pgx.Connect(ctx, p.dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `LISTEN emit_outbox`); err != nil {
		return err
	}
	wake()
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return err
		}
		wake()
	}
}
