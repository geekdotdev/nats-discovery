// Package dns names brokers and boxes, and can keep those names' records in
// Route 53.
//
// A name contains the address it stands for, so its record never needs to
// change: it is only added and removed. That also makes it safe for every
// replica to do this work at once, with no leader.
package dns

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	"github.com/aws/aws-sdk-go-v2/service/route53/types"
)

const (
	ttl       = 300  // seconds
	batchSize = 1000 // the most changes Route 53 takes in one request

	checkEvery  = 5 * time.Second  // look for new names
	listEvery   = 5 * time.Minute  // compare with what the zone really holds
	retryAfter  = 30 * time.Second // after a failure
	spreadLimit = 3 * time.Minute  // the longest wait for Route 53's servers

	// removeAfter is how long a record must have been unwanted.
	removeAfter = 10 * time.Minute
	// removeSilentAfter is the same for the box of a site that reports no
	// address at all. People at the site may still be using the name.
	removeSilentAfter = 7 * 24 * time.Hour
)

// Host is what a name stands for. Site is empty for a broker.
type Host struct {
	IP   netip.Addr
	Site string
}

// Name returns h's name under domain, such as 203-0-113-7.nats.example.com or
// 192-168-1-20.site1.edge.example.com.
func (h Host) Name(domain string) string {
	n := strings.ReplaceAll(h.IP.String(), ".", "-") + "."
	if h.Site != "" {
		n += h.Site + "."
	}
	return n + domain
}

// parse is the reverse of Name.
func parse(name, domain string) (Host, bool) {
	labels, ok := strings.CutSuffix(name, "."+domain)
	if !ok {
		return Host{}, false
	}
	first, site, _ := strings.Cut(labels, ".")
	ip, err := netip.ParseAddr(strings.ReplaceAll(first, "-", "."))
	h := Host{ip, site}
	return h, err == nil && ip.Is4() && !strings.Contains(site, ".") && h.Name(domain) == name
}

// API is the part of Route 53 that this uses.
type API interface {
	route53.ListResourceRecordSetsAPIClient
	route53.GetChangeAPIClient
	ChangeResourceRecordSets(context.Context, *route53.ChangeResourceRecordSetsInput, ...func(*route53.Options)) (*route53.ChangeResourceRecordSetsOutput, error)
}

// Config describes one kind of name.
type Config struct {
	API    API
	ZoneID string
	Domain string // in lower case, with no dot at the end
	Boxes  bool   // names are for boxes rather than brokers
	Hosts  func() []Host
	Log    *slog.Logger
}

// Records keeps the records for one domain.
type Records struct {
	Config
	now func() time.Time

	// Used only by the goroutine that syncs.
	unwanted map[string]time.Time // since when
	nextList time.Time
	nextTry  time.Time

	mu     sync.RWMutex
	listed bool
	ready  map[string]bool
}

// New returns Records that do nothing until Run.
func New(c Config) *Records {
	return &Records{Config: c, now: time.Now, unwanted: map[string]time.Time{}, ready: map[string]bool{}}
}

// Run keeps the records up to date until ctx ends.
func (r *Records) Run(ctx context.Context) {
	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for {
		r.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Ready reports whether clients can resolve name. Until the zone has been read
// once it says yes, so that a restart while Route 53 can't be reached doesn't
// withhold names that work.
func (r *Records) Ready(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return !r.listed || r.ready[name]
}

func (r *Records) step(ctx context.Context) {
	now := r.now()
	if now.Before(r.nextTry) {
		return
	}
	if err := r.sync(ctx, now); err != nil && ctx.Err() == nil {
		r.nextTry = r.now().Add(retryAfter)
		r.Log.Error("could not update DNS records", "domain", r.Domain, "error", err)
	}
}

func (r *Records) sync(ctx context.Context, now time.Time) error {
	want := map[string]Host{}
	reporting := map[string]bool{} // sites with a current address
	for _, h := range r.Hosts() {
		name := h.Name(r.Domain)
		want[name] = h
		reporting[h.Site] = true
		delete(r.unwanted, name)
	}

	var remove map[string]Host
	if !now.Before(r.nextList) {
		have, err := r.list(ctx)
		if err != nil {
			return fmt.Errorf("list: %w", err)
		}
		r.nextList = now.Add(listEvery)
		r.setListed(have)
		remove = r.expired(now, have, want, reporting)
	}

	add := map[string]Host{}
	for name, h := range want {
		if !r.isReady(name) {
			add[name] = h
		}
	}
	// Add first: a name that can't be removed mustn't hold up a new one.
	addErr := r.change(ctx, types.ChangeActionUpsert, add)
	return errors.Join(addErr, r.change(ctx, types.ChangeActionDelete, remove))
}

// expired returns the records to remove. Only records in exactly the form this
// service writes ever get here; see list.
func (r *Records) expired(now time.Time, have, want map[string]Host, reporting map[string]bool) map[string]Host {
	for name := range r.unwanted {
		if _, ok := have[name]; !ok {
			delete(r.unwanted, name) // already gone
		}
	}
	if len(want) == 0 && !r.Boxes {
		// No brokers at all means that something is wrong, not that all these
		// names should go.
		clear(r.unwanted)
		return nil
	}
	out := map[string]Host{}
	for name, h := range have {
		if _, ok := want[name]; ok {
			continue
		}
		since, ok := r.unwanted[name]
		if !ok {
			r.unwanted[name] = now
			continue
		}
		wait := removeAfter
		if r.Boxes && !reporting[h.Site] {
			wait = removeSilentAfter
		}
		if now.Sub(since) >= wait {
			out[name] = h
		}
	}
	return out
}

// list returns the records in the zone that this service wrote: simple A
// records whose name and value are the same address.
func (r *Records) list(ctx context.Context) (map[string]Host, error) {
	out := map[string]Host{}
	pages := route53.NewListResourceRecordSetsPaginator(r.API, &route53.ListResourceRecordSetsInput{
		HostedZoneId: &r.ZoneID, StartRecordName: &r.Domain})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, s := range page.ResourceRecordSets {
			name := strings.TrimSuffix(aws.ToString(s.Name), ".")
			if name != r.Domain && !strings.HasSuffix(name, "."+r.Domain) {
				return out, nil // names are sorted by domain, so there are no more
			}
			h, ok := parse(name, r.Domain)
			if ok && (h.Site != "") == r.Boxes && (!r.Boxes || h.IP.IsPrivate()) &&
				s.Type == types.RRTypeA && s.SetIdentifier == nil && aws.ToInt64(s.TTL) == ttl &&
				len(s.ResourceRecords) == 1 && aws.ToString(s.ResourceRecords[0].Value) == h.IP.String() {
				out[name] = h
			}
		}
	}
	return out, nil
}

// change adds or removes hosts' records and, when adding, waits until all of
// Route 53's servers have them.
func (r *Records) change(ctx context.Context, action types.ChangeAction, hosts map[string]Host) error {
	batch := make([]types.Change, 0, min(len(hosts), batchSize))
	var errs []error
	send := func() {
		if len(batch) > 0 {
			errs = append(errs, r.send(ctx, action, batch))
			batch = batch[:0]
		}
	}
	for name, h := range hosts {
		if action == types.ChangeActionDelete {
			r.setReady(name, false) // stop handing it out first
		}
		batch = append(batch, types.Change{Action: action, ResourceRecordSet: &types.ResourceRecordSet{
			Name: aws.String(name), Type: types.RRTypeA, TTL: aws.Int64(ttl),
			ResourceRecords: []types.ResourceRecord{{Value: aws.String(h.IP.String())}}}})
		if len(batch) == batchSize {
			send()
		}
	}
	send()
	return errors.Join(errs...)
}

func (r *Records) send(ctx context.Context, action types.ChangeAction, batch []types.Change) error {
	out, err := r.API.ChangeResourceRecordSets(ctx, &route53.ChangeResourceRecordSetsInput{
		HostedZoneId: &r.ZoneID, ChangeBatch: &types.ChangeBatch{Changes: batch}})
	var invalid *types.InvalidChangeBatch
	if errors.As(err, &invalid) {
		if len(batch) > 1 {
			// One bad change refuses them all, so split until it is alone.
			half := len(batch) / 2
			return errors.Join(r.send(ctx, action, batch[:half]), r.send(ctx, action, batch[half:]))
		}
		if action == types.ChangeActionDelete {
			return nil // another replica removed it, or the next list tries again
		}
	}
	if err != nil {
		return fmt.Errorf("%s %s and %d more: %w", action, aws.ToString(batch[0].ResourceRecordSet.Name), len(batch)-1, err)
	}
	if action == types.ChangeActionUpsert {
		err := route53.NewResourceRecordSetsChangedWaiter(r.API, func(o *route53.ResourceRecordSetsChangedWaiterOptions) {
			o.MinDelay, o.MaxDelay = 2*time.Second, 10*time.Second
		}).Wait(ctx, &route53.GetChangeInput{Id: out.ChangeInfo.Id}, spreadLimit)
		if err != nil {
			return fmt.Errorf("wait for new records: %w", err)
		}
	}
	for _, c := range batch {
		name := aws.ToString(c.ResourceRecordSet.Name)
		r.setReady(name, action == types.ChangeActionUpsert)
		r.Log.Info("DNS record changed", "action", action, "name", name)
	}
	return nil
}

// setListed records what the zone holds. The first time, everything in it
// counts as ready. Later, a name that others removed stops being ready.
func (r *Records) setListed(have map[string]Host) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.listed {
		for name := range have {
			r.ready[name] = true
		}
	}
	for name := range r.ready {
		if _, ok := have[name]; !ok {
			delete(r.ready, name)
		}
	}
	r.listed = true
}

func (r *Records) isReady(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.ready[name]
}

func (r *Records) setReady(name string, ready bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ready {
		r.ready[name] = true
	} else {
		delete(r.ready, name)
	}
}
