package ceph

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const acceptHeader = "application/vnd.ceph.api.v1.0+json"

type Client struct {
	base      string
	username  string
	password  string
	http      *http.Client
	mu        sync.Mutex
	token     string
	tokenTime time.Time
}

func NewClient(rawURL, username, password string, insecure bool, timeout time.Duration) *Client {
	base := strings.TrimRight(rawURL, "/")
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if insecure {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	return &Client{
		base:     base,
		username: username,
		password: password,
		http:     &http.Client{Transport: transport, Timeout: timeout},
	}
}

func (c *Client) Base() string { return c.base }

func (c *Client) login(ctx context.Context) error {
	body, err := json.Marshal(map[string]string{"username": c.username, "password": c.password})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.base+"/api/auth", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", acceptHeader)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ceph auth: %s", resp.Status)
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	if out.Token == "" {
		return fmt.Errorf("ceph auth returned empty token")
	}
	c.token = out.Token
	c.tokenTime = time.Now()
	return nil
}

func (c *Client) Get(ctx context.Context, path string, out any) error {
	c.mu.Lock()
	if c.token == "" {
		if err := c.login(ctx); err != nil {
			c.mu.Unlock()
			return err
		}
	}
	token := c.token
	c.mu.Unlock()

	status, err := c.getWithToken(ctx, token, path, out)
	if err == nil {
		return nil
	}
	if status == 401 {
		c.mu.Lock()
		c.token = ""
		if reloginErr := c.login(ctx); reloginErr != nil {
			c.mu.Unlock()
			return fmt.Errorf("re-login: %w (after %v)", reloginErr, err)
		}
		token = c.token
		c.mu.Unlock()
		_, err = c.getWithToken(ctx, token, path, out)
		return err
	}
	return err
}

func (c *Client) getWithToken(ctx context.Context, token, path string, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.base+"/api"+path, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", acceptHeader)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 401 {
		io.Copy(io.Discard, resp.Body)
		return 401, fmt.Errorf("unauthorized")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("GET %s: %s", path, resp.Status)
	}
	return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) HealthMinimal(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.Get(ctx, "/health/minimal", &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) OSDs(ctx context.Context) ([]map[string]any, error) {
	var out []map[string]any
	if err := c.Get(ctx, "/osd", &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) Pools(ctx context.Context) ([]map[string]any, error) {
	var out []map[string]any
	if err := c.Get(ctx, "/pool", &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) Monitor(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.Get(ctx, "/monitor", &out); err != nil {
		return nil, err
	}
	return out, nil
}

func Str(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return fmt.Sprintf("%v", t)
	case nil:
		return ""
	default:
		return fmt.Sprintf("%v", t)
	}
}

func Num(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case json.Number:
		f, _ := t.Float64()
		return f
	case int:
		return float64(t)
	case int64:
		return float64(t)
	default:
		return 0
	}
}
