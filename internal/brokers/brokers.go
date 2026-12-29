// Package brokers follows the NATS brokers through the events they publish in
// the system account. NATS has no stored list of brokers: each one announces
// itself with a heartbeat, and a crashed one just stops.
package brokers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	heartbeats = "$SYS.SERVER.*.STATSZ" // at least every 10 seconds
	draining   = "$SYS.SERVER.*.LAMEDUCK"
	stopped    = "$SYS.SERVER.*.SHUTDOWN"
	ping       = "$SYS.REQ.SERVER.PING"

	// Silence is how long a broker may be quiet before it counts as gone.
	Silence = 30 * time.Second

	tagPrefix = "ip:"
)

// Broker is a broker that clients can connect to.
type Broker struct {
	Region string // the name of its cluster
	IP     netip.Addr
}

type broker struct {
	Broker
	seen     time.Time
	draining bool
}

// Registry is the live list of brokers. It is safe for concurrent use.
type Registry struct {
	now func() time.Time
	log *slog.Logger

	mu        sync.Mutex
	connected bool
	byID      map[string]*broker
}

func newRegistry(log *slog.Logger) *Registry {
	return &Registry{now: time.Now, log: log, connected: true, byID: map[string]*broker{}}
}

// Watch follows the brokers over nc, a connection to the system account, until
// ctx ends. It takes over nc's disconnect and reconnect handlers.
func Watch(ctx context.Context, nc *nats.Conn, log *slog.Logger) (*Registry, error) {
	r := newRegistry(log)
	inbox := nc.NewInbox()
	subs := map[string]nats.MsgHandler{
		heartbeats: r.onAlive,
		inbox:      r.onAlive, // answers to a ping are heartbeats too
		draining:   r.onDraining,
		stopped:    r.onStopped,
	}
	var active []*nats.Subscription
	stop := func() {
		for _, s := range active {
			_ = s.Unsubscribe()
		}
	}
	for subject, handler := range subs {
		s, err := nc.Subscribe(subject, handler)
		if err != nil {
			stop()
			return nil, fmt.Errorf("subscribe to %s: %w", subject, err)
		}
		active = append(active, s)
	}
	context.AfterFunc(ctx, stop)

	ask := func() {
		if err := nc.PublishRequest(ping, inbox, nil); err != nil {
			log.Warn("could not ask the brokers to report", "error", err)
		}
	}
	nc.SetDisconnectErrHandler(func(nc *nats.Conn, err error) {
		if nc.IsClosed() {
			return // we closed it
		}
		log.Warn("system account connection lost; keeping the current brokers", "error", err)
		r.setConnected(false)
	})
	nc.SetReconnectHandler(func(*nats.Conn) {
		log.Info("system account connection is back")
		r.setConnected(true)
		ask()
	})
	ask()
	return r, nil
}

// setConnected records whether heartbeats can arrive. While they can't, silence
// says nothing about a broker, so none expire. Afterwards each gets a full
// period to report again.
func (r *Registry) setConnected(c bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c && !r.connected {
		for _, b := range r.byID {
			b.seen = r.now()
		}
	}
	r.connected = c
}

func (r *Registry) onAlive(m *nats.Msg) {
	var event struct {
		Server struct {
			ID      string   `json:"id"`
			Name    string   `json:"name"`
			Cluster string   `json:"cluster"`
			Tags    []string `json:"tags"`
		} `json:"server"`
	}
	if err := json.Unmarshal(m.Data, &event); err != nil || event.Server.ID == "" {
		return
	}
	s := event.Server
	ip, ok := address(s.Tags)
	if !ok {
		// Not reachable from outside, or a leaf that shares the system account.
		r.log.Debug("ignoring a server with no usable ip tag", "server", s.Name)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.byID[s.ID]
	if b == nil {
		b = &broker{}
		r.byID[s.ID] = b
		r.log.Info("broker added", "server", s.Name, "region", s.Cluster, "ip", ip)
	}
	b.Broker = Broker{Region: s.Cluster, IP: ip}
	b.seen = r.now()
}

func (r *Registry) onDraining(m *nats.Msg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b := r.byID[serverID(m.Subject)]; b != nil {
		// Keep it: it still sends heartbeats, which must not bring it back.
		b.draining = true
		r.log.Info("broker is shutting down", "ip", b.IP)
	}
}

func (r *Registry) onStopped(m *nats.Msg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := serverID(m.Subject)
	if b := r.byID[id]; b != nil {
		delete(r.byID, id)
		r.log.Info("broker stopped", "ip", b.IP)
	}
}

// List returns the brokers to hand out, ordered by region and address.
func (r *Registry) List() []Broker {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Broker, 0, len(r.byID))
	for id, b := range r.byID {
		if r.connected && r.now().Sub(b.seen) > Silence {
			delete(r.byID, id)
			r.log.Warn("broker went silent", "ip", b.IP)
			continue
		}
		if !b.draining {
			out = append(out, b.Broker)
		}
	}
	slices.SortFunc(out, func(a, b Broker) int {
		if c := strings.Compare(a.Region, b.Region); c != 0 {
			return c
		}
		return a.IP.Compare(b.IP)
	})
	// A broker that crashed and restarted has a new ID and the same address.
	return slices.Compact(out)
}

func address(tags []string) (netip.Addr, bool) {
	for _, t := range tags {
		if v, ok := strings.CutPrefix(t, tagPrefix); ok {
			ip, err := netip.ParseAddr(v)
			return ip, err == nil && ip.Is4()
		}
	}
	return netip.Addr{}, false
}

func serverID(subject string) string {
	if t := strings.Split(subject, "."); len(t) == 4 {
		return t[2]
	}
	return ""
}
