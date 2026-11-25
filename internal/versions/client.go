package versions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"tagweir/internal/ledger"
)

type Client struct {
	address *url.URL
	hc      *http.Client
	token   string
}

type StatusError struct {
	Status  int
	Code    ledger.Code
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

func NewClient(address, token string, hc *http.Client) (*Client, error) {
	u, err := url.Parse(address)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid TagWeir service address")
	}
	return &Client{address: u, hc: hc, token: token}, nil
}

func (c *Client) url(path string, q url.Values) string {
	request := *c.address
	request.Path = strings.TrimRight(request.Path, "/") + path
	request.RawPath = ""
	request.RawQuery = q.Encode()
	return request.String()
}

func (c *Client) request(ctx context.Context, method, path string, query url.Values, body any) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url(path, query), reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	var fault errorBody
	_ = json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&fault)
	return nil, &StatusError{Status: resp.StatusCode, Code: fault.Code, Message: fault.Message}
}

func (c *Client) json(ctx context.Context, method, path string, query url.Values, body, result any) error {
	resp, err := c.request(ctx, method, path, query, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(resp.Body, 8<<20))
	if err := decoder.Decode(result); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected trailing data from TagWeir")
	}
	return nil
}

func base(collection string) (string, error) {
	if err := ledger.ValidateID("collection", collection); err != nil {
		return "", err
	}
	return "/v1/collections/" + collection, nil
}

func (c *Client) Health(ctx context.Context) error {
	var ready struct{ Status string }
	if err := c.json(ctx, http.MethodGet, "/healthz", nil, nil, &ready); err != nil {
		return err
	}
	if ready.Status != "ready" {
		return errors.New("TagWeir service is not ready")
	}
	return nil
}

func (c *Client) Position(ctx context.Context, collection string, barrier Barrier, waitMS int) (Position, bool, error) {
	path, err := base(collection)
	if err != nil {
		return Position{}, false, err
	}
	query := url.Values{}
	for key, n := range map[string]int64{
		"epoch": barrier.Epoch, "tail": barrier.Tail, "published": barrier.Published,
		"received": barrier.Received, "wait_ms": int64(waitMS),
	} {
		if n > 0 {
			query.Set(key, strconv.FormatInt(n, 10))
		}
	}
	var output struct {
		Position
		Met bool `json:"met"`
	}
	err = c.json(ctx, http.MethodGet, path+"/position", query, nil, &output)
	return output.Position, output.Met, err
}

func (c *Client) Write(ctx context.Context, collection string, batch ledger.Write) (ledger.WriteReceipt, error) {
	path, err := base(collection)
	if err != nil {
		return ledger.WriteReceipt{}, err
	}
	var out ledger.WriteReceipt
	err = c.json(ctx, http.MethodPost, path+"/revisions", nil, batch, &out)
	return out, err
}

func (c *Client) Export(ctx context.Context, collection string, window url.Values, take func(ledger.Revision) error) (int64, error) {
	path, err := base(collection)
	if err != nil {
		return 0, err
	}
	resp, err := c.request(ctx, http.MethodGet, path+"/export", window, nil)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	var start exportLine
	if err := dec.Decode(&start); err != nil {
		return 0, fmt.Errorf("export start: %w", err)
	}
	if start.Type != "start" || start.View == nil || start.View.Epoch < 1 || start.View.Through < 0 {
		return 0, errors.New("invalid export start")
	}
	var count, seq int64
	for {
		var record exportLine
		if err := dec.Decode(&record); err != nil {
			return count, fmt.Errorf("export ended before its completion record: %w", err)
		}
		switch record.Type {
		case "revision":
			r := record.Revision
			if r == nil || r.Collection != collection || r.Seq <= seq || r.Seq > start.View.Through {
				return count, errors.New("export changed collection or sequence order")
			}
			if err := take(*r); err != nil {
				return count, err
			}
			count++
			seq = r.Seq
		case "complete":
			if record.Count == nil || *record.Count != count {
				return count, errors.New("export terminal count differed from the body")
			}
			if err := dec.Decode(new(any)); err != io.EOF {
				return count, errors.New("unexpected data after export completion")
			}
			return count, nil
		case "interrupted":
			return count, errors.New("server interrupted the export")
		default:
			return count, fmt.Errorf("unknown export record %q", record.Type)
		}
	}
}
