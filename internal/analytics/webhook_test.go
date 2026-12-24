package analytics

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestWebhookTLSIdempotencyRedirectAndCredentialSilence(t *testing.T) {
	var received atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") != "queuelens-alert-7" || r.Header.Get("Authorization") != "Bearer synthetic-private-token" {
			t.Error("missing authenticated idempotent delivery")
		}
		var event Notification
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil || event.ID != 7 || event.Transition != "fired" {
			t.Error("invalid notification body", err)
		}
		received.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	webhook, err := NewWebhook(server.URL, "synthetic-private-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer webhook.Close()
	event := Notification{ID: 7, AlertID: 1, Transition: "fired"}
	for range 2 {
		if err = webhook.Send(t.Context(), event); err != nil {
			t.Fatal(err)
		}
	}
	if received.Load() != 2 {
		t.Fatal("receiver requests missing")
	}
	redirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, server.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	redirectHook, err := NewWebhook(redirect.URL, "synthetic-private-token", redirect.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer redirectHook.Close()
	if err = redirectHook.Send(t.Context(), event); err != ErrDelivery || strings.Contains(err.Error(), "synthetic-private-token") {
		t.Fatal("redirect/error boundary", err)
	}
	if received.Load() != 2 {
		t.Fatal("redirect followed")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err = webhook.Send(cancelled, event); err != ErrDelivery {
		t.Fatal("cancellation was ignored", err)
	}
	if _, err = NewWebhook("http://localhost/hook", "", nil); err != ErrInvalid {
		t.Fatal("plaintext accepted")
	}
}
