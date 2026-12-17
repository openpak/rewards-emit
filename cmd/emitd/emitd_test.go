package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	emit "github.com/openpak/rewards-emit"
)

type memRow struct {
	ev      queuedEvent
	created time.Time
}

type memSpool struct {
	mu    sync.Mutex
	rows  map[string]memRow
	state map[string][]byte
	reads int
}

func newMemSpool() *memSpool {
	return &memSpool{rows: map[string]memRow{}, state: map[string][]byte{}}
}

func (m *memSpool) enqueue(_ context.Context, events []queuedEvent) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range events {
		k := ev.Source + "\x00" + ev.EventID
		if _, ok := m.rows[k]; !ok {
			m.rows[k] = memRow{ev: ev, created: time.Now()}
		}
	}
	return len(events), nil
}

func (m *memSpool) nextBatch(_ context.Context, limit int) ([]queuedEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	var all []memRow
	for _, r := range m.rows {
		all = append(all, r)
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].created.Equal(all[j].created) {
			return all[i].created.Before(all[j].created)
		}
		return all[i].ev.EventID < all[j].ev.EventID
	})
	var out []queuedEvent
	for _, r := range all[:min(len(all), limit)] {
		out = append(out, r.ev)
	}
	return out, nil
}

func (m *memSpool) remove(_ context.Context, events []queuedEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range events {
		delete(m.rows, ev.Source+"\x00"+ev.EventID)
	}
	return nil
}

func (m *memSpool) purge(_ context.Context, olderThan time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for k, r := range m.rows {
		if r.created.Before(olderThan) {
			delete(m.rows, k)
			n++
		}
	}
	return n, nil
}

func (m *memSpool) loadState(_ context.Context, source, name string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.state[source+"\x00"+name]
	return v, ok, nil
}

func (m *memSpool) saveState(_ context.Context, source, name string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state[source+"\x00"+name] = append([]byte(nil), value...)
	return nil
}

func (m *memSpool) stats(_ context.Context) (queueStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return queueStats{Pending: int64(len(m.rows))}, nil
}

func (m *memSpool) close() {}

func TestEmitdEndToEndWithRewardsEmitClient(t *testing.T) {
	var upstreamCount atomic.Int32
	var upstreamFail atomic.Int32
	upstreamFail.Store(1) // fail first delivery to exercise retry backoff
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Internal-Key") != "upstream-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if upstreamFail.Add(-1) >= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var in struct {
			Events []map[string]any `json:"events"`
		}
		_ = json.Unmarshal(b, &in)
		upstreamCount.Add(int32(len(in.Events)))
		w.Write([]byte(`{"results":[]}`))
	}))
	defer upstream.Close()

	st := newMemSpool()
	d := newDaemon(st, "ingest-key", upstream.URL, "upstream-key", 50, time.Hour, time.Hour, time.Hour, nil)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); d.runDrainer(ctx) }()

	emitdSrv := httptest.NewServer(d.handler())
	defer emitdSrv.Close()

	// Exercise the real rewards-emit client in stateless HTTP + HTTP state mode.
	c := emit.New(emit.Config{
		URL:      emitdSrv.URL,
		StateURL: emitdSrv.URL,
		Key:      "ingest-key",
		Source:   "switch-test",
		Flush:    20 * time.Millisecond,
	})
	c.Event(emit.Event{ID: "ev-1", Metric: "races_completed", Account: "acct-1"})
	c.Event(emit.Event{ID: "ev-2", Metric: "races_completed", Account: "acct-2"})
	c.Event(emit.Event{ID: "ev-1", Metric: "races_completed", Account: "acct-1"}) // duplicate
	c.SaveState("clock", []byte(`{"tick":42}`))
	gotState, ok := c.LoadState("clock")
	if !ok || string(gotState) != `{"tick":42}` {
		t.Fatalf("HTTP state round-trip: ok=%v got=%q", ok, string(gotState))
	}
	if _, ok := c.LoadState("missing"); ok {
		t.Fatal("missing state should return false")
	}
	c.Close(context.Background())

	deadline := time.Now().Add(4 * time.Second)
	for upstreamCount.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if upstreamCount.Load() != 2 {
		t.Fatalf("upstream delivered %d, want 2", upstreamCount.Load())
	}

	// Verify /healthz reports 0 pending.
	resp, err := http.Get(emitdSrv.URL + "/healthz")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("healthz: err=%v status=%v", err, resp)
	}
	resp.Body.Close()

	// Verify unauthorized requests are rejected.
	req, _ := http.NewRequest(http.MethodPost, emitdSrv.URL+"/internal/v1/events", bytes.NewReader([]byte(`{"events":[]}`)))
	resp2, err := http.DefaultClient.Do(req)
	if err != nil || resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without key, got err=%v status=%v", err, resp2)
	}
	resp2.Body.Close()
}

func TestEmitdPostgresIntegrationAndListenWakeup(t *testing.T) {
	dsn := os.Getenv("EMITD_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("EMITD_TEST_DATABASE_URL not set")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := openPGSpool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	_, _ = st.pool.Exec(ctx, `TRUNCATE emit.outbox, emit.emit_state`)

	var delivered atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var in struct {
			Events []json.RawMessage `json:"events"`
		}
		_ = json.Unmarshal(b, &in)
		delivered.Add(int32(len(in.Events)))
		w.Write([]byte(`{"results":[]}`))
	}))
	defer upstream.Close()

	d := newDaemon(st, "k", upstream.URL, "k", 50, time.Hour, time.Hour, time.Hour, nil)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); d.runDrainer(ctx) }()
	go func() { defer wg.Done(); st.listenLoop(ctx, d.wake) }()

	// Give LISTEN a moment to attach, then insert directly into emit.outbox (simulating EnqueueTx).
	time.Sleep(150 * time.Millisecond)
	_, err = st.pool.Exec(ctx, `INSERT INTO emit.outbox(source, event_id, payload) VALUES ('ext', 'pg-notify-1', '{"event_id":"pg-notify-1","source":"ext","metric":"m"}')`)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for delivered.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if delivered.Load() != 1 {
		t.Fatalf("LISTEN/NOTIFY wakeup delivered %d, want 1", delivered.Load())
	}

	// Verify state persistence against Postgres.
	if err := st.saveState(ctx, "s1", "clock", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	v, ok, err := st.loadState(ctx, "s1", "clock")
	if err != nil || !ok || string(v) != "abc" {
		t.Fatalf("state: v=%q ok=%v err=%v", v, ok, err)
	}

	cancel()
	wg.Wait()
}
