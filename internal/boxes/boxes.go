// Package boxes keeps the local address of each customer's edge boxes.
//
// A box publishes a heartbeat in its own tenant's NATS account, on
// "discovery.box.<site>". This service's account imports that subject from each
// tenant's account as "tenant.<tenant>.discovery.box.<site>". So the tenant is
// added by NATS and the site is limited by the box's permissions: neither is
// taken from the message.
package boxes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	subject = "tenant.*.discovery.box.*"
	queue   = "nats-discovery" // one replica stores each heartbeat

	// OnlineFor is how long after a heartbeat a box counts as online. Boxes
	// should send one every 30 seconds.
	OnlineFor = 90 * time.Second
	// KeepFor is how long the last address of a silent box is kept.
	KeepFor = 24 * time.Hour
)

// Box is one site's box.
type Box struct {
	Site   string
	IP     netip.Addr
	Online bool
}

type entry struct {
	ip   netip.Addr
	seen time.Time
}

// name limits tenants and sites to what is safe as one subject token and, for
// a site, as one DNS label.
var name = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidName reports whether s can be used as a tenant or site name.
func ValidName(s string) bool { return name.MatchString(s) }

// Registry holds every box's address, by tenant. It is safe for concurrent use.
type Registry struct {
	now   func() time.Time
	log   *slog.Logger
	known func(tenant string) bool

	mu       sync.RWMutex
	byTenant map[string]map[string]entry
}

func newRegistry(known func(string) bool, log *slog.Logger) *Registry {
	return &Registry{now: time.Now, log: log, known: known, byTenant: map[string]map[string]entry{}}
}

// Bucket opens the bucket that replicas share, creating it if it doesn't exist.
// JetStream may not be ready when this starts, so it keeps trying until ctx ends.
func Bucket(ctx context.Context, js jetstream.JetStream, bucket string, replicas int) (jetstream.KeyValue, error) {
	for {
		kv, err := openBucket(ctx, js, bucket, replicas)
		if err == nil {
			return kv, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("bucket %s: %w", bucket, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func openBucket(ctx context.Context, js jetstream.JetStream, bucket string, replicas int) (jetstream.KeyValue, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	kv, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:      bucket,
			Description: "Local addresses of edge boxes, by tenant and site",
			TTL:         KeepFor,
			Replicas:    replicas,
		})
	}
	return kv, err
}

// Watch follows heartbeats arriving on nc until ctx ends. It returns once
// everything already in kv has been read.
//
// Every replica hears every heartbeat itself. The bucket is only for what a
// replica missed, such as while it was restarting: when a broker stops, a watch
// that was running on it can stall for 20 seconds.
func Watch(ctx context.Context, nc *nats.Conn, kv jetstream.KeyValue, known func(tenant string) bool, log *slog.Logger) (*Registry, error) {
	r := newRegistry(known, log)
	w, err := kv.WatchAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("watch %s: %w", kv.Bucket(), err)
	}
	loaded := make(chan struct{})
	go func() {
		for e := range w.Updates() {
			if e == nil { // the end of what was already there
				close(loaded)
				continue
			}
			r.apply(e.Key(), e.Value(), e.Created(), e.Operation() == jetstream.KeyValuePut)
		}
	}()
	select {
	case <-loaded:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	hear, err := nc.Subscribe(subject, func(m *nats.Msg) {
		key, value, err := r.accept(m.Subject, m.Data)
		if err != nil {
			log.Warn("ignoring a box heartbeat", "subject", m.Subject, "error", err)
			return
		}
		r.apply(key, value, r.now(), true)
	})
	if err != nil {
		_ = w.Stop()
		return nil, fmt.Errorf("subscribe to %s: %w", subject, err)
	}
	store, err := nc.QueueSubscribe(subject, queue, func(m *nats.Msg) {
		key, value, err := r.accept(m.Subject, m.Data)
		if err != nil {
			return // logged above
		}
		put, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, err := kv.Put(put, key, value); err != nil && ctx.Err() == nil {
			log.Error("could not store a box's address", "key", key, "error", err)
		}
	})
	if err != nil {
		_ = hear.Unsubscribe()
		_ = w.Stop()
		return nil, fmt.Errorf("subscribe to %s: %w", subject, err)
	}
	context.AfterFunc(ctx, func() {
		_ = hear.Unsubscribe()
		_ = store.Unsubscribe()
		_ = w.Stop()
	})
	return r, nil
}

type heartbeat struct {
	IP netip.Addr `json:"ip"`
}

// accept checks a heartbeat and returns what to store for it.
func (r *Registry) accept(subject string, data []byte) (key string, value []byte, err error) {
	t := strings.Split(subject, ".")
	if len(t) != 5 {
		return "", nil, errors.New("unexpected subject")
	}
	tenant, site := t[1], t[4]
	if !ValidName(site) {
		return "", nil, errors.New("the site is not a valid name")
	}
	if !r.known(tenant) {
		return "", nil, errors.New("unknown tenant")
	}
	ip, err := parse(data)
	if err != nil {
		return "", nil, err
	}
	value, err = json.Marshal(heartbeat{ip})
	return tenant + "." + site, value, err
}

// parse reads a heartbeat. Only private IPv4 addresses are accepted, so that a
// box can't send its tenant's browsers to a server on the internet.
func parse(data []byte) (netip.Addr, error) {
	var h heartbeat
	if err := json.Unmarshal(data, &h); err != nil {
		return netip.Addr{}, fmt.Errorf("bad message: %w", err)
	}
	if !h.IP.Is4() || !h.IP.IsPrivate() {
		return netip.Addr{}, fmt.Errorf("%q is not a private IPv4 address", h.IP)
	}
	return h.IP, nil
}

// apply records an address heard or stored at a time. A stored one that arrives
// late doesn't replace a newer one.
func (r *Registry) apply(key string, value []byte, at time.Time, put bool) {
	tenant, site, ok := strings.Cut(key, ".")
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !put {
		delete(r.byTenant[tenant], site)
		return
	}
	ip, err := parse(value)
	if err != nil {
		r.log.Warn("ignoring a stored address", "key", key, "error", err)
		return
	}
	if r.byTenant[tenant] == nil {
		r.byTenant[tenant] = map[string]entry{}
	}
	if !at.Before(r.byTenant[tenant][site].seen) {
		r.byTenant[tenant][site] = entry{ip, at}
	}
}

// All returns every tenant's boxes, in no particular order. It is for DNS, and
// not for answering anybody.
func (r *Registry) All() []Box {
	r.mu.RLock()
	tenants := slices.Collect(maps.Keys(r.byTenant))
	r.mu.RUnlock()
	var out []Box
	for _, t := range tenants {
		out = append(out, r.List(t)...)
	}
	return out
}

// List returns one tenant's boxes, ordered by site.
func (r *Registry) List(tenant string) []Box {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := []Box{}
	for site, e := range r.byTenant[tenant] {
		// The bucket drops old entries without telling watchers.
		if age := r.now().Sub(e.seen); age <= KeepFor {
			out = append(out, Box{Site: site, IP: e.ip, Online: age <= OnlineFor})
		}
	}
	slices.SortFunc(out, func(a, b Box) int { return strings.Compare(a.Site, b.Site) })
	return out
}
