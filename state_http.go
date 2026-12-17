package emit

import (
	"bytes"
	"context"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
)

const maxHTTPStateBytes = 256 << 10

func (c *Client) httpLoadState(ctx context.Context, name string) ([]byte, bool) {
	u := strings.TrimRight(c.cfg.StateURL, "/") + "/internal/v1/state/" + url.PathEscape(c.cfg.Source) + "/" + url.PathEscape(name)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		log.Printf("rewards-emit: load state %q: %v", name, err)
		return nil, false
	}
	req.Header.Set("X-Internal-Key", c.cfg.Key)
	resp, err := c.cfg.HTTP.Do(req)
	if err != nil {
		log.Printf("rewards-emit: load state %q: %v", name, err)
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, false
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		log.Printf("rewards-emit: load state %q: http %d", name, resp.StatusCode)
		return nil, false
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPStateBytes+1))
	if err != nil {
		log.Printf("rewards-emit: load state %q: %v", name, err)
		return nil, false
	}
	if len(b) > maxHTTPStateBytes {
		log.Printf("rewards-emit: load state %q: response exceeds %d bytes", name, maxHTTPStateBytes)
		return nil, false
	}
	return b, true
}

func (c *Client) httpSaveState(ctx context.Context, name string, v []byte) {
	u := strings.TrimRight(c.cfg.StateURL, "/") + "/internal/v1/state/" + url.PathEscape(c.cfg.Source) + "/" + url.PathEscape(name)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(v))
	if err != nil {
		log.Printf("rewards-emit: save state %q: %v", name, err)
		return
	}
	req.Header.Set("X-Internal-Key", c.cfg.Key)
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.cfg.HTTP.Do(req)
	if err != nil {
		log.Printf("rewards-emit: save state %q: %v", name, err)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("rewards-emit: save state %q: http %d", name, resp.StatusCode)
	}
}
