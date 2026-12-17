# rewards-emit

Tiny client that OpenPak game servers use to report server-observed facts (a race finished, a
course uploaded, a trade completed) to the rewards service, `POST /internal/v1/events`.

- Async and buffered: `Event` never blocks and never returns an error.
- Batched (50 per request), retried with backoff, dropped after 6 hours undelivered.
- A full queue drops the new event rather than slowing the game.
- Disabled (a no-op) when `REWARDS_EVENTS_URL` or `REWARDS_EVENTS_KEY` is unset; a nil client is fine too.
- Optional durable queue in Postgres (see below); pgx is the only dependency.

```go
rw := emit.FromEnv("nex-mario-kart-8")           // REWARDS_EVENTS_URL, REWARDS_EVENTS_KEY[_FILE]
defer rw.Close(ctx)
rw.Event(emit.Event{
    ID:     "mk8:race:" + raceID + ":" + pid,     // stable per occurrence: retries never double count
    Metric: "kart_races_completed.mk8",
    Player: &emit.Identity{Namespace: "wiiu", Subject: pid},
})
```

Only emit from the code path that proved the action. Metric names, the per-game signals and the
caps are in the rewards repo's `docs/metrics.md`. Events are deduplicated by `ID` for 60 days.

## Sessions (vendor hosts without a matchmaking store)

`emit.NewSessions(rw, "game_sessions.<game>", 0)` plus `Watch(ctx, 20*time.Second, snapshot)` turns a host's room
table into session events: a player counts once per room after `REWARDS_SESSION_MIN` (default 3 minutes) of
unbroken time with at least one other mapped player. `snapshot` returns `[]emit.Room{ID, Players []Identity}`;
a host that only sees join and leave events can keep an `emit.Registry` and pass `Registry.Snapshot`. Room ids
must be unique over time (they are the dedupe key). For a Switch title the identity is
`{Namespace: "switch", Subject: <BAAS user id>}`.

Durable clock: `Sessions.State()` / `Restore(State)` (JSON-friendly) and `SetOnTick(func(State))` let a host keep the
clock in Postgres so a restart loses no half-served session. Rewards dedupes event ids for 60 days, so a restored
"emitted" set is belt and braces.

## Durable queue and state (Postgres)

Set `REWARDS_EMIT_DATABASE_URL` (or `Config.DatabaseURL`) and the client keeps its queue in Postgres, schema `emit`
(created on first start; role needs CREATE on the database). `Event` still never blocks: it hands the event to a
channel and a writer inserts it at once into `emit.outbox(source, event_id, payload, created)`; the sender posts pending
rows oldest first and deletes them on success (rewards dedupes by event id, so retries are safe). `Close` flushes the
channel to the database. Rows older than `MaxAge` (default 7 days when DB-backed) are purged hourly (and on startup/shutdown), and idle databases are only polled on enqueue (plus a 5-minute safety-net check). Pool is max 2 connections (idle connections close after 2 minutes).
If the database is unreachable at start the client logs loudly, uses the memory queue and retries the connection.
Unset: the memory queue, exactly as before. `source` isolates each service's rows in the shared database.

- `rw.LoadState(name) ([]byte, bool)` / `rw.SaveState(name, v)` read and write `emit.emit_state` (over Postgres when `DatabaseURL` is set, or over HTTP when `StateURL` / `REWARDS_STATE_URL` is set; no-ops otherwise).
- `rw.PersistSessions(name, sessions)` restores the session clock now and saves it on every tick; call it before `Watch`.

## Centralized spooler (`cmd/emitd`)

Instead of giving every game server its own PostgreSQL connection pool and outbox poller, run one `emitd` container per host (`ghcr.io/openpak/rewards-emit:latest`). `emitd` exposes:

- `POST /internal/v1/events` — wire-compatible with `rewards`; persists rows into `emit.outbox` and wakes one central drainer immediately.
- `GET /internal/v1/state/{source}/{name}` and `PUT /internal/v1/state/{source}/{name}` — HTTP-backed `emit.emit_state` for session clocks (`REWARDS_STATE_URL`).
- `GET /healthz` — Postgres readiness, queued row count and oldest pending age.

`emitd` listens on `EMITD_LISTEN_ADDR` (default `:20185`), uses `EMITD_DATABASE_URL` (or `REWARDS_EMIT_DATABASE_URL` / `*_FILE`), forwards to `EMITD_REWARDS_URL` with `EMITD_REWARDS_KEY`, and also wakes on PostgreSQL `LISTEN emit_outbox` for external `EnqueueTx` inserts. Game servers simply point `REWARDS_EVENTS_URL` (and optionally `REWARDS_STATE_URL`) at `emitd` and leave `REWARDS_EMIT_DATABASE_URL` unset.

## Shared wallet

Use one stateless client per title and platform. Enable only the operations the game supports.

```go
wallet := emit.Wallet{
    Profile: emit.Profile{Game: "example-racer", Namespace: "switch",
        Inventory: true, Shop: true, Redeem: true, Currency: "TOKENS"},
    URL: rewardsURL, Key: eventsKey,
}
inv, err := wallet.InventoryFor(ctx, subject, previousETag)
```

Keep the previous snapshot only for that authenticated subject. On Unchanged, reuse it.
Otherwise replace it and map Balance to the cosmetic currency. Offers returns prices,
Buy takes the displayed price and a stable transaction ID, and SetEquipped reports a slot.
Retry an ambiguous purchase with the same ID. Recheck inventory after checkout.
Profiles describe protocol support and do not authorize callers.

For transactional event delivery use Client.EnqueueTx with the same PostgreSQL
database and source as the durable emitter. Return the error to the transaction
owner so a failed insert rolls back together with the game result. The usual
queue age limit and event acceptance window still apply. Monitor dropped events.
