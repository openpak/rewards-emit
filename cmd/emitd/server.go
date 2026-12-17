package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const (
	maxEventsBodyBytes = 2 << 20
	maxStateBodyBytes  = 256 << 10
	maxKeyLen          = 128
)

type daemon struct {
	store         spoolStore
	ingestKey     string
	rewardsURL    string
	rewardsKey    string
	httpClient    *http.Client
	batchSize     int
	maxAge        time.Duration
	sweepInterval time.Duration
	purgeInterval time.Duration

	wakeCh    chan struct{}
	delivered atomic.Int64
	dropped   atomic.Int64
}

func newDaemon(st spoolStore, ingestKey, rewardsURL, rewardsKey string, batchSize int, maxAge, sweepInterval, purgeInterval time.Duration, hc *http.Client) *daemon {
	if batchSize <= 0 || batchSize > 100 {
		batchSize = 100
	}
	if maxAge <= 0 {
		maxAge = 7 * 24 * time.Hour
	}
	if sweepInterval <= 0 {
		sweepInterval = 5 * time.Minute
	}
	if purgeInterval <= 0 {
		purgeInterval = time.Hour
	}
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &daemon{
		store:         st,
		ingestKey:     ingestKey,
		rewardsURL:    strings.TrimRight(rewardsURL, "/"),
		rewardsKey:    rewardsKey,
		httpClient:    hc,
		batchSize:     batchSize,
		maxAge:        maxAge,
		sweepInterval: sweepInterval,
		purgeInterval: purgeInterval,
		wakeCh:        make(chan struct{}, 1),
	}
}

func (d *daemon) wake() {
	select {
	case d.wakeCh <- struct{}{}:
	default:
	}
}

func (d *daemon) authorized(r *http.Request) bool {
	got := r.Header.Get("X-Internal-Key")
	return len(got) == len(d.ingestKey) && subtle.ConstantTimeCompare([]byte(got), []byte(d.ingestKey)) == 1
}

func (d *daemon) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", d.handleHealth)
	mux.HandleFunc("POST /internal/v1/events", d.handleEvents)
	mux.HandleFunc("GET /internal/v1/state/{source}/{name}", d.handleGetState)
	mux.HandleFunc("PUT /internal/v1/state/{source}/{name}", d.handlePutState)
	return mux
}

func (d *daemon) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	st, err := d.store.stats(ctx)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "error"})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":             "ok",
		"pending":            st.Pending,
		"oldest_age_seconds": st.OldestAgeSeconds,
	})
}

func (d *daemon) handleEvents(w http.ResponseWriter, r *http.Request) {
	if !d.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxEventsBodyBytes+1))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(body) > maxEventsBodyBytes {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	var in struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if len(in.Events) == 0 {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":0,"results":[]}`))
		return
	}
	rows := make([]queuedEvent, 0, len(in.Events))
	for _, raw := range in.Events {
		var meta struct {
			EventID string `json:"event_id"`
			Source  string `json:"source"`
			Metric  string `json:"metric"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil || meta.EventID == "" || meta.Metric == "" {
			http.Error(w, "each event requires event_id and metric", http.StatusBadRequest)
			return
		}
		src := meta.Source
		if src == "" {
			src = "unknown"
		}
		rows = append(rows, queuedEvent{Source: src, EventID: meta.EventID, Payload: raw})
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	n, err := d.store.enqueue(ctx, rows)
	if err != nil {
		log.Printf("emitd: enqueue: %v", err)
		http.Error(w, "storage error", http.StatusServiceUnavailable)
		return
	}
	d.wake()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"accepted": n, "results": []any{}})
}

func validPart(s string) bool {
	return s != "" && len(s) <= maxKeyLen && !strings.ContainsRune(s, 0)
}

func (d *daemon) handleGetState(w http.ResponseWriter, r *http.Request) {
	if !d.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	source, name := r.PathValue("source"), r.PathValue("name")
	if !validPart(source) || !validPart(name) {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	v, ok, err := d.store.loadState(ctx, source, name)
	if err != nil {
		log.Printf("emitd: load state %s/%s: %v", source, name, err)
		http.Error(w, "storage error", http.StatusServiceUnavailable)
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(v)
}

func (d *daemon) handlePutState(w http.ResponseWriter, r *http.Request) {
	if !d.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	source, name := r.PathValue("source"), r.PathValue("name")
	if !validPart(source) || !validPart(name) {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxStateBodyBytes+1))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(body) > maxStateBodyBytes {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := d.store.saveState(ctx, source, name, body); err != nil {
		log.Printf("emitd: save state %s/%s: %v", source, name, err)
		http.Error(w, "storage error", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// runDrainer drains emit.outbox whenever signalled, plus on the safety sweep and purge timers.
func (d *daemon) runDrainer(ctx context.Context) {
	sweep := time.NewTicker(d.sweepInterval)
	defer sweep.Stop()
	purge := time.NewTicker(d.purgeInterval)
	defer purge.Stop()

	backoff := time.Duration(0)
	var retryTimer *time.Timer
	var retryCh <-chan time.Time
	stopRetry := func() {
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
			retryCh = nil
		}
	}
	defer stopRetry()

	doPurge := func() {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if n, err := d.store.purge(pctx, time.Now().Add(-d.maxAge)); err != nil {
			log.Printf("emitd: purge: %v", err)
		} else if n > 0 {
			d.dropped.Add(n)
			log.Printf("emitd: purged %d expired outbox row(s)", n)
		}
	}

	doDrain := func() {
		if d.drainAll(ctx) {
			backoff = 0
			stopRetry()
			return
		}
		if ctx.Err() != nil {
			return
		}
		backoff = min(max(backoff*2, time.Second), time.Minute)
		stopRetry()
		retryTimer = time.NewTimer(backoff)
		retryCh = retryTimer.C
	}

	// Startup: purge expired rows and drain any leftovers from before restart.
	doPurge()
	doDrain()

	for {
		select {
		case <-ctx.Done():
			return
		case <-d.wakeCh:
			if retryCh == nil {
				doDrain()
			}
		case <-retryCh:
			stopRetry()
			doDrain()
		case <-sweep.C:
			if retryCh == nil {
				doDrain()
			}
		case <-purge.C:
			doPurge()
		}
	}
}

func (d *daemon) drainAll(ctx context.Context) bool {
	for {
		if ctx.Err() != nil {
			return false
		}
		bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rows, err := d.store.nextBatch(bctx, d.batchSize)
		cancel()
		if err != nil {
			log.Printf("emitd: read outbox: %v", err)
			return false
		}
		if len(rows) == 0 {
			return true
		}
		if !d.forwardBatch(ctx, rows) {
			return false
		}
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = d.store.remove(rctx, rows)
		cancel()
		if err != nil {
			log.Printf("emitd: delete outbox: %v", err)
			return false
		}
	}
}

func (d *daemon) forwardBatch(ctx context.Context, rows []queuedEvent) bool {
	events := make([]json.RawMessage, 0, len(rows))
	for _, r := range rows {
		events = append(events, r.Payload)
	}
	body, err := json.Marshal(struct {
		Events []json.RawMessage `json:"events"`
	}{Events: events})
	if err != nil {
		d.dropped.Add(int64(len(rows)))
		return true
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.rewardsURL+"/internal/v1/events", bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Key", d.rewardsKey)
	resp, err := d.httpClient.Do(req)
	if err != nil {
		log.Printf("emitd: forward batch of %d: %v", len(rows), err)
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		d.delivered.Add(int64(len(rows)))
		return true
	}
	if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
		d.dropped.Add(int64(len(rows)))
		log.Printf("emitd: batch of %d refused with %d; dropped", len(rows), resp.StatusCode)
		return true
	}
	log.Printf("emitd: upstream returned %d for batch of %d; retrying", resp.StatusCode, len(rows))
	return false
}
