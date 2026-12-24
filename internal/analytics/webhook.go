package analytics

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var ErrDelivery = errors.New("alert webhook delivery failed")

type Sender interface {
	Send(context.Context, Notification) error
}

type Webhook struct {
	endpoint, token string
	client          *http.Client
}

func NewWebhook(endpoint, token string, client *http.Client) (*Webhook, error) {
	if endpoint == "" {
		if token != "" {
			return nil, ErrInvalid
		}
		return nil, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || len(endpoint) > 2048 ||
		len(token) > 8192 || strings.ContainsAny(endpoint+token, "\r\n\x00") {
		return nil, ErrInvalid
	}
	if client == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxConnsPerHost, transport.MaxIdleConnsPerHost, transport.MaxIdleConns = 2, 2, 2
		client = &http.Client{Transport: transport}
	}
	copyClient := *client
	copyClient.Timeout = 3 * time.Second
	copyClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &Webhook{endpoint: endpoint, token: token, client: &copyClient}, nil
}

func (w *Webhook) Send(ctx context.Context, n Notification) error {
	if w == nil || n.ID < 1 || n.AlertID < 1 || (n.Transition != "fired" && n.Transition != "resolved") {
		return ErrDelivery
	}
	body, err := json.Marshal(n)
	if err != nil || len(body) > 16384 {
		return ErrDelivery
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.endpoint, bytes.NewReader(body))
	if err != nil {
		return ErrDelivery
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "queuelens-alert-"+strconv.FormatInt(n.ID, 10))
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	response, err := w.client.Do(req)
	if err != nil {
		return ErrDelivery
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return ErrDelivery
	}
	return nil
}

func (w *Webhook) Close() {
	if w != nil {
		w.client.CloseIdleConnections()
	}
}
