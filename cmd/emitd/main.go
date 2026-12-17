// emitd is the centralized host spooler and outbox drainer for OpenPak rewards events.
// Game servers POST events and GET/PUT session state over plain HTTP without holding
// database credentials or polling Postgres.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func secret(names ...string) (string, error) {
	for _, name := range names {
		if f := strings.TrimSpace(os.Getenv(name + "_FILE")); f != "" {
			b, err := os.ReadFile(f)
			if err != nil {
				return "", fmt.Errorf("%s_FILE: %w", name, err)
			}
			if v := strings.TrimSpace(string(b)); v != "" {
				return v, nil
			}
		}
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return v, nil
		}
	}
	return "", nil
}

func durEnv(k string, def time.Duration) (time.Duration, error) {
	s := strings.TrimSpace(os.Getenv(k))
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", k)
	}
	return d, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dsn, err := secret("EMITD_DATABASE_URL", "REWARDS_EMIT_DATABASE_URL")
	if err != nil || dsn == "" {
		return fmt.Errorf("emitd: EMITD_DATABASE_URL (or REWARDS_EMIT_DATABASE_URL) is required: %v", err)
	}
	rewardsURL := env("EMITD_REWARDS_URL", env("REWARDS_EVENTS_URL", ""))
	if rewardsURL == "" {
		return errors.New("emitd: EMITD_REWARDS_URL (or REWARDS_EVENTS_URL) is required")
	}
	rewardsKey, err := secret("EMITD_REWARDS_KEY", "REWARDS_EVENTS_KEY")
	if err != nil || rewardsKey == "" {
		return fmt.Errorf("emitd: EMITD_REWARDS_KEY (or REWARDS_EVENTS_KEY) is required: %v", err)
	}
	ingestKey, err := secret("EMITD_INGEST_KEY")
	if err != nil {
		return fmt.Errorf("emitd: EMITD_INGEST_KEY: %w", err)
	}
	if ingestKey == "" {
		ingestKey = rewardsKey
	}
	maxAge, err := durEnv("EMITD_MAX_AGE", 7*24*time.Hour)
	if err != nil {
		return err
	}
	sweep, err := durEnv("EMITD_SWEEP_INTERVAL", 5*time.Minute)
	if err != nil {
		return err
	}
	purge, err := durEnv("EMITD_PURGE_INTERVAL", time.Hour)
	if err != nil {
		return err
	}
	batch := 100
	if s := strings.TrimSpace(os.Getenv("EMITD_BATCH")); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 || n > 100 {
			return errors.New("emitd: EMITD_BATCH must be 1..100")
		}
		batch = n
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	st, err := openPGSpool(ctx, dsn)
	if err != nil {
		return fmt.Errorf("emitd: postgres: %w", err)
	}
	defer st.close()

	d := newDaemon(st, ingestKey, rewardsURL, rewardsKey, batch, maxAge, sweep, purge, nil)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		d.runDrainer(ctx)
	}()
	go func() {
		defer wg.Done()
		st.listenLoop(ctx, d.wake)
	}()

	srv := &http.Server{
		Addr:              env("EMITD_LISTEN_ADDR", ":20185"),
		Handler:           d.handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	errs := make(chan error, 1)
	log.Printf("emitd: listening on %s -> %s (batch=%d sweep=%s)", srv.Addr, rewardsURL, batch, sweep)
	go func() { errs <- srv.ListenAndServe() }()

	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	stop()
	wg.Wait()
	// Final best-effort drain after HTTP stops accepting new writes.
	drainCtx, dcancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer dcancel()
	d.drainAll(drainCtx)
	return nil
}
