package emit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Profile describes what the native protocol supports. It never sets prices or awards.
type Profile struct {
	Game, Namespace                string
	Inventory, Shop, Redeem, Equip bool
	Currency                       string
}

// Wallet is a stateless adapter. Keep player identity and any cached reply per session.
type Wallet struct {
	Profile
	URL, Key string
	HTTP     *http.Client
}
type Ref struct {
	GameRef string `json:"game_ref"`
	Slot    string `json:"slot"`
	Price   int    `json:"price"`
	Owned   bool   `json:"owned"`
}
type Snapshot struct {
	Account   string            `json:"account"`
	Balance   int64             `json:"balance"`
	WalletRev int64             `json:"wallet_rev"`
	Frozen    bool              `json:"frozen"`
	Owned     []Ref             `json:"owned"`
	Base      []Ref             `json:"base"`
	Items     []Ref             `json:"items"`
	Equipped  map[string]string `json:"equipped"`
	Receipt   int64             `json:"receipt"`
	ETag      string            `json:"-"`
	Unchanged bool              `json:"-"`
}
type Refusal struct {
	Status int
	Code   string `json:"code"`
}

func (e *Refusal) Error() string { return fmt.Sprintf("rewards: %d %s", e.Status, e.Code) }

var ErrUnsupported = errors.New("rewards: missing adapter capability or identity")

func (w Wallet) InventoryFor(ctx context.Context, subject, etag string) (Snapshot, error) {
	if !w.Inventory {
		return Snapshot{}, ErrUnsupported
	}
	return w.request(ctx, http.MethodGet, "inventory", subject, etag, nil)
}
func (w Wallet) Offers(ctx context.Context, subject string) (Snapshot, error) {
	if !w.Shop {
		return Snapshot{}, ErrUnsupported
	}
	return w.request(ctx, http.MethodGet, "shop", subject, "", nil)
}
func (w Wallet) Buy(ctx context.Context, subject, ref, id string, price int) (Snapshot, error) {
	if !w.Redeem || !w.Inventory || !w.Shop || w.Currency == "" || ref == "" || id == "" || price < 0 {
		return Snapshot{}, ErrUnsupported
	}
	return w.request(ctx, http.MethodPost, "redeem", subject, "", map[string]any{"game_ref": ref, "trans_id": id, "expected_price": price})
}
func (w Wallet) SetEquipped(ctx context.Context, subject, slot, ref string) (Snapshot, error) {
	if !w.Inventory || !w.Equip || slot == "" {
		return Snapshot{}, ErrUnsupported
	}
	return w.request(ctx, http.MethodPut, "equipped", subject, "", map[string]any{"slot": slot, "game_ref": ref})
}

func (w Wallet) request(ctx context.Context, method, path, subject, etag string, body map[string]any) (Snapshot, error) {
	var out Snapshot
	if w.Game == "" || w.Namespace == "" || subject == "" || w.Key == "" || w.URL == "" {
		return out, ErrUnsupported
	}
	endpoint := strings.TrimRight(w.URL, "/") + "/internal/v1/adapter/" + path
	var payload []byte
	if body == nil {
		endpoint += "?" + url.Values{"namespace": {w.Namespace}, "game": {w.Game}, "subject": {subject}}.Encode()
	} else {
		body["namespace"], body["subject"], body["game"] = w.Namespace, subject, w.Game
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return out, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(payload))
	if err != nil {
		return out, err
	}
	req.Header.Set("X-Internal-Key", w.Key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	client := w.HTTP
	if client == nil {
		client = &http.Client{Timeout: 4 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 304 && etag != "" {
		return Snapshot{Unchanged: true, ETag: etag}, nil
	}
	dec := json.NewDecoder(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != 200 {
		refusal := &Refusal{Status: resp.StatusCode}
		_ = dec.Decode(refusal)
		return out, refusal
	}
	var reply struct {
		*Snapshot
		Amount *int64 `json:"balance"`
	}
	reply.Snapshot = &out
	if err := dec.Decode(&reply); err != nil {
		return Snapshot{}, err
	}
	if reply.Amount == nil || *reply.Amount < 0 {
		return Snapshot{}, errors.New("rewards: invalid balance")
	}
	out.Balance = *reply.Amount
	out.ETag = resp.Header.Get("ETag")
	return out, nil
}

// EnqueueTx records an observation atomically with a game's own result. The
// configured PostgreSQL emitter must use this same database and source.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, e Event) error {
	if !c.Enabled() || c.store() == nil || tx == nil || e.ID == "" || e.Metric == "" || (e.Account == "" && e.Player == nil) {
		return ErrUnsupported
	}
	payload, err := json.Marshal(c.wire(e))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO emit.outbox(source,event_id,payload) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, c.cfg.Source, e.ID, payload)
	if err == nil {
		c.dbDirty.Store(true)
	}
	return err
}
