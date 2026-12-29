package brokers

import (
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type clock struct{ t time.Time }

func setup() (*Registry, *clock) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	r := newRegistry(slog.New(slog.DiscardHandler))
	r.now = func() time.Time { return c.t }
	return r, c
}

func (r *Registry) beat(id, region, tags string) {
	r.onAlive(&nats.Msg{Subject: "$SYS.SERVER." + id + ".STATSZ",
		Data: fmt.Appendf(nil, `{"server":{"id":%q,"name":"n","cluster":%q,"tags":[%s]}}`, id, region, tags)})
}

func want(t *testing.T, r *Registry, when string, ips ...string) {
	t.Helper()
	got := []string{}
	for _, b := range r.List() {
		got = append(got, b.IP.String())
	}
	if !slices.Equal(got, ips) && len(got)+len(ips) > 0 {
		t.Fatalf("%s: got %v, want %v", when, got, ips)
	}
}

func TestBrokerLifecycle(t *testing.T) {
	r, c := setup()
	want(t, r, "at first")
	r.beat("A", "us", `"ip:203.0.113.1"`)
	r.beat("B", "us", `"zone:a","ip:203.0.113.2"`)
	want(t, r, "after heartbeats", "203.0.113.1", "203.0.113.2")

	r.onDraining(&nats.Msg{Subject: "$SYS.SERVER.A.LAMEDUCK"})
	r.beat("A", "us", `"ip:203.0.113.1"`)
	want(t, r, "a heartbeat while draining", "203.0.113.2")

	r.onStopped(&nats.Msg{Subject: "$SYS.SERVER.B.SHUTDOWN"})
	want(t, r, "after a clean stop")

	r.beat("C", "us", `"ip:203.0.113.3"`)
	c.t = c.t.Add(Silence)
	want(t, r, "at the limit", "203.0.113.3")
	c.t = c.t.Add(time.Second)
	want(t, r, "after a crash")
}

func TestRestartedBrokerIsListedOnce(t *testing.T) {
	r, _ := setup()
	r.beat("OLD", "us", `"ip:203.0.113.1"`)
	r.beat("NEW", "us", `"ip:203.0.113.1"`)
	want(t, r, "after a crash and restart", "203.0.113.1")
}

func TestKeepsBrokersWhileDisconnected(t *testing.T) {
	r, c := setup()
	r.beat("A", "us", `"ip:203.0.113.1"`)
	r.setConnected(false)
	c.t = c.t.Add(time.Hour)
	want(t, r, "while disconnected", "203.0.113.1")
	r.setConnected(true)
	want(t, r, "just after reconnecting", "203.0.113.1")
	c.t = c.t.Add(Silence + time.Second)
	want(t, r, "if it never reports again")
}

func TestIgnoresServersWithNoUsableAddress(t *testing.T) {
	r, _ := setup()
	for _, tags := range []string{"", `"zone:a"`, `"ip:"`, `"ip:nope"`, `"ip:2001:db8::1"`} {
		r.beat("X", "us", tags)
	}
	r.onAlive(&nats.Msg{Data: []byte("not json")})
	want(t, r, "after unusable heartbeats")
}
