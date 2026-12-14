package emit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWalletContract(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Internal-Key") != "test" {
			t.Error("missing key")
		}
		switch r.URL.Path {
		case "/internal/v1/adapter/inventory":
			if r.URL.Query().Get("subject") != "a+b" {
				t.Error("identity")
			}
			if r.Header.Get("If-None-Match") == `"1"` {
				w.WriteHeader(304)
				return
			}
			w.Header().Set("ETag", `"1"`)
			w.Write([]byte(`{"balance":90,"wallet_rev":1,"owned":[{"game_ref":"hat"}]}`))
		case "/internal/v1/adapter/redeem":
			var b map[string]any
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b["expected_price"] != float64(80) || b["game"] != "racer" {
				t.Error(b)
			}
			switch b["trans_id"] {
			case "bad":
				w.Write([]byte("{}"))
			case "poor":
				w.WriteHeader(402)
				w.Write([]byte(`{"code":"insufficient"}`))
			default:
				w.Write([]byte(`{"balance":10,"receipt":15}`))
			}
		default:
			t.Error(r.URL)
		}
	}))
	defer srv.Close()
	w := Wallet{Profile: Profile{Game: "racer", Namespace: "example", Inventory: true}, URL: srv.URL, Key: "test"}
	if _, err := w.Buy(ctx, "a", "hat", "id", 80); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	inv, err := w.InventoryFor(ctx, "a+b", "")
	if err != nil || inv.Balance != 90 || inv.Owned[0].GameRef != "hat" {
		t.Fatal(inv, err)
	}
	if v, err := w.InventoryFor(ctx, "a+b", inv.ETag); err != nil || !v.Unchanged {
		t.Fatal(v, err)
	}
	w.Shop, w.Redeem, w.Currency = true, true, "tokens"
	if v, err := w.Buy(ctx, "a", "hat", "id", 80); err != nil || v.Balance != 10 || v.Receipt != 15 {
		t.Fatal(v, err)
	}
	if _, err := w.Buy(ctx, "a", "hat", "bad", 80); err == nil {
		t.Fatal("missing balance accepted")
	}
	var refused *Refusal
	if _, err := w.Buy(ctx, "a", "hat", "poor", 80); !errors.As(err, &refused) || refused.Status != 402 {
		t.Fatal(err)
	}
}
