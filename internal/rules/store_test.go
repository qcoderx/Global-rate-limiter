package rules

import (
	"testing"
	"time"

	"github.com/vegait/ratelimiter/internal/limiter"
)

// newSnapshotStore builds a Store with a fixed snapshot, bypassing
// Postgres so the pure lookup logic can be tested in isolation.
func newSnapshotStore(clients []Client, rules map[string]limiter.Rule) *Store {
	s := &Store{defaultLimit: 60, defaultWindow: time.Minute}
	snap := &snapshot{
		rules:   rules,
		clients: map[string]Client{},
		byKey:   map[string]Client{},
	}
	for _, c := range clients {
		snap.clients[c.ID] = c
		if c.APIKey != "" {
			snap.byKey[c.APIKey] = c
		}
	}
	s.snap.Store(snap)
	return s
}

func TestAuthenticate(t *testing.T) {
	s := newSnapshotStore([]Client{
		{ID: "a", APIKey: "key-a", Active: true},
		{ID: "b", APIKey: "key-b", Active: false}, // suspended client
	}, nil)

	t.Run("valid active key resolves", func(t *testing.T) {
		c, ok := s.Authenticate("key-a")
		if !ok || c.ID != "a" {
			t.Fatalf("got (%+v, %v), want client a", c, ok)
		}
	})

	t.Run("inactive client is rejected even with a correct key", func(t *testing.T) {
		if _, ok := s.Authenticate("key-b"); ok {
			t.Fatal("a suspended client must not authenticate")
		}
	})

	t.Run("unknown key is rejected", func(t *testing.T) {
		if _, ok := s.Authenticate("nope"); ok {
			t.Fatal("unknown key authenticated")
		}
	})

	t.Run("empty key is rejected without a lookup", func(t *testing.T) {
		if _, ok := s.Authenticate(""); ok {
			t.Fatal("empty key authenticated")
		}
	})
}

// TestLookupRulePrecedence covers the resolution order the hot path
// depends on: exact rule > client-wide "*" rule > global default.
func TestLookupRulePrecedence(t *testing.T) {
	s := newSnapshotStore(
		[]Client{{ID: "a", APIKey: "k", Active: true}},
		map[string]limiter.Rule{
			key("a", "stripe"): {ClientID: "a", Resource: "stripe", Limit: 30, Window: time.Minute},
			key("a", "*"):      {ClientID: "a", Resource: "*", Limit: 100, Window: time.Minute},
		},
	)

	if r := s.Lookup("a", "stripe"); r.Limit != 30 {
		t.Errorf("exact rule: limit = %d, want 30", r.Limit)
	}
	if r := s.Lookup("a", "openai"); r.Limit != 100 || r.Resource != "openai" {
		t.Errorf("client-wide fallback: got limit %d resource %q, want 100/openai", r.Limit, r.Resource)
	}
	if r := s.Lookup("unknown", "whatever"); r.Limit != 60 {
		t.Errorf("global default: limit = %d, want 60", r.Limit)
	}
}

// BenchmarkAuthenticate documents that auth cost is flat regardless of
// how many clients exist — the whole point of the api_key index. A linear
// scan would show this number growing with the client count.
func BenchmarkAuthenticate(b *testing.B) {
	clients := make([]Client, 5000)
	for i := range clients {
		clients[i] = Client{
			ID:     string(rune('a'+i%26)) + itoa(i),
			APIKey: "key-" + itoa(i),
			Active: true,
		}
	}
	s := newSnapshotStore(clients, nil)
	// Worst case for a scan: the last key inserted.
	target := "key-" + itoa(len(clients)-1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := s.Authenticate(target); !ok {
			b.Fatal("expected hit")
		}
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
