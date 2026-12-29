package dns

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	"github.com/aws/aws-sdk-go-v2/service/route53/types"
)

// zone is a stand-in for Route 53 that holds one zone in memory.
type zone struct {
	sets     map[string]types.ResourceRecordSet
	down     error
	conflict string // a name that can't be written
	onWait   func()
	changes  int
}

func (z *zone) ListResourceRecordSets(context.Context, *route53.ListResourceRecordSetsInput, ...func(*route53.Options)) (*route53.ListResourceRecordSetsOutput, error) {
	return &route53.ListResourceRecordSetsOutput{ResourceRecordSets: slices.Collect(maps.Values(z.sets))}, z.down
}

func (z *zone) GetChange(context.Context, *route53.GetChangeInput, ...func(*route53.Options)) (*route53.GetChangeOutput, error) {
	if z.onWait != nil {
		z.onWait()
	}
	return &route53.GetChangeOutput{ChangeInfo: &types.ChangeInfo{Status: types.ChangeStatusInsync}}, nil
}

func (z *zone) ChangeResourceRecordSets(_ context.Context, in *route53.ChangeResourceRecordSetsInput, _ ...func(*route53.Options)) (*route53.ChangeResourceRecordSetsOutput, error) {
	if z.down != nil {
		return nil, z.down
	}
	next := maps.Clone(z.sets)
	for _, c := range in.ChangeBatch.Changes {
		name := *c.ResourceRecordSet.Name
		_, exists := next[name]
		if name == z.conflict || (c.Action == types.ChangeActionDelete && !exists) {
			return nil, &types.InvalidChangeBatch{}
		}
		if c.Action == types.ChangeActionDelete {
			delete(next, name)
		} else {
			next[name] = *c.ResourceRecordSet
		}
	}
	z.sets, z.changes = next, z.changes+1
	return &route53.ChangeResourceRecordSetsOutput{ChangeInfo: &types.ChangeInfo{Id: aws.String("c")}}, nil
}

func record(name, value string) types.ResourceRecordSet {
	return types.ResourceRecordSet{Name: aws.String(name + "."), Type: types.RRTypeA, TTL: aws.Int64(ttl),
		ResourceRecords: []types.ResourceRecord{{Value: aws.String(value)}}}
}

func (z *zone) put(name, value string) { z.sets[name] = record(name, value) }

type fixture struct {
	*Records
	t     *testing.T
	zone  *zone
	hosts []Host
	at    time.Time
}

func setup(t *testing.T, boxes bool) *fixture {
	f := &fixture{t: t, zone: &zone{sets: map[string]types.ResourceRecordSet{}}, at: time.Unix(1_800_000_000, 0)}
	domain := "nats.example.com"
	if boxes {
		domain = "edge.example.com"
	}
	f.Records = New(Config{API: f.zone, ZoneID: "Z", Domain: domain, Boxes: boxes,
		Hosts: func() []Host { return f.hosts }, Log: slog.New(slog.DiscardHandler)})
	f.now = func() time.Time { return f.at }
	return f
}

func host(ip, site string) Host { return Host{netip.MustParseAddr(ip), site} }

// after lets d pass in steps, as Run would.
func (f *fixture) after(d time.Duration) {
	for end := f.at.Add(d); f.at.Before(end); {
		f.at = f.at.Add(min(listEvery, end.Sub(f.at)))
		f.step(f.t.Context())
	}
}

func (f *fixture) want(when string, names ...string) {
	f.t.Helper()
	got := slices.Sorted(maps.Keys(f.zone.sets))
	slices.Sort(names)
	if !slices.Equal(got, names) {
		f.t.Fatalf("%s: zone holds %q, want %q", when, got, names)
	}
}

func TestNames(t *testing.T) {
	for _, h := range []Host{host("203.0.113.7", ""), host("192.168.1.20", "site1")} {
		if got, ok := parse(h.Name("x.com"), "x.com"); !ok || got != h {
			t.Errorf("%v became %v, %v", h, got, ok)
		}
	}
	for _, name := range []string{"x.com", "www.x.com", "1-2-3.x.com", "1-2-3-4-5.x.com", "01-2-3-4.x.com",
		"1-2-3-4.a.b.x.com", "1-2-3-4.y.com", "1-2-3-4.evilx.com", "1.2.3.4.x.com", "1-2-3-4..x.com"} {
		if h, ok := parse(name, "x.com"); ok {
			t.Errorf("%s was taken for %v", name, h)
		}
	}
}

func TestBrokerRecords(t *testing.T) {
	const a, b = "203-0-113-1.nats.example.com", "203-0-113-2.nats.example.com"
	f := setup(t, false)
	f.hosts = []Host{host("203.0.113.1", ""), host("203.0.113.2", "")}
	waited := false
	f.zone.onWait = func() {
		waited = true
		if f.Ready(a) {
			t.Error("ready before Route 53's servers have it")
		}
	}
	f.step(t.Context())
	f.want("at first", a, b)
	if !waited || !f.Ready(a) || !f.Ready(b) || f.Ready("203-0-113-9.nats.example.com") {
		t.Fatal("wrong names are ready")
	}
	f.after(time.Hour)
	if f.zone.changes != 1 {
		t.Fatalf("%d changes with nothing new", f.zone.changes)
	}

	f.hosts = f.hosts[:1]
	f.after(removeAfter)
	f.want("just after one went", a, b)
	f.after(2 * listEvery)
	f.want("later", a)

	delete(f.zone.sets, a)
	f.after(listEvery)
	f.want("after somebody deleted a record", a)

	f.hosts = nil
	f.after(24 * time.Hour)
	f.want("with no brokers at all", a)
}

func TestBrokerThatComesBackKeepsItsRecord(t *testing.T) {
	f := setup(t, false)
	both := []Host{host("203.0.113.1", ""), host("203.0.113.2", "")}
	for range 20 { // away for a little less than the limit, again and again
		f.hosts = both
		f.after(listEvery)
		f.hosts = both[:1]
		f.after(removeAfter)
	}
	if f.zone.changes != 1 {
		t.Fatalf("%d changes", f.zone.changes)
	}
}

func TestLeavesOtherRecordsAlone(t *testing.T) {
	for _, boxes := range []bool{false, true} {
		f := setup(t, boxes)
		f.hosts = []Host{host("10.0.0.1", "")}
		if boxes {
			f.hosts = []Host{host("10.0.0.1", "site1")}
		}
		d := f.Domain
		f.zone.put("example.com", "198.51.100.1")
		f.zone.put("www."+d, "198.51.100.1")
		f.zone.put("203-0-113-9."+d, "198.51.100.1") // another address
		f.zone.put("203-0-113-9.other.example.com", "203.0.113.9")
		f.zone.put("203-0-113-8.site9.edge.example.com", "203.0.113.8") // not private, so not a box
		txt := record("203-0-113-7."+d, "x")
		txt.Type = types.RRTypeTxt
		f.zone.sets["203-0-113-7."+d] = txt
		ttl := record("203-0-113-6."+d, "203.0.113.6")
		ttl.TTL = aws.Int64(60)
		f.zone.sets["203-0-113-6."+d] = ttl
		before := slices.Collect(maps.Keys(f.zone.sets))
		f.after(30 * 24 * time.Hour)
		f.want("a month later", append(before, f.hosts[0].Name(d))...)
	}
}

func TestBoxRecords(t *testing.T) {
	const old, now, other = "10-0-0-1.site1.edge.example.com", "10-0-0-2.site1.edge.example.com", "10-0-0-9.site2.edge.example.com"
	f := setup(t, true)
	f.hosts = []Host{host("10.0.0.1", "site1"), host("10.0.0.9", "site2")}
	f.step(t.Context())
	f.hosts = []Host{host("10.0.0.2", "site1")}
	f.after(time.Hour)
	f.want("one box moved, one went silent", now, other)
	f.after(removeSilentAfter)
	f.want("a week later", now)
	f.hosts = nil
	f.after(2 * removeSilentAfter)
	f.want("no boxes at all")
	_ = old
}

func TestFailures(t *testing.T) {
	const a, b = "203-0-113-1.nats.example.com", "203-0-113-2.nats.example.com"
	f := setup(t, false)
	f.hosts = []Host{host("203.0.113.1", "")}
	f.zone.put(a, "203.0.113.1")
	f.zone.down = errors.New("unreachable")
	f.after(time.Hour)
	if !f.Ready(a) {
		t.Fatal("a restart without Route 53 withheld a name")
	}
	f.zone.down = nil
	f.after(retryAfter)
	if !f.Ready(a) || f.zone.changes != 0 {
		t.Fatal("a record that already existed isn't ready")
	}

	f.zone.conflict = "203-0-113-13.nats.example.com"
	for i := 1; i < 30; i++ {
		f.hosts = append(f.hosts, host(fmt.Sprintf("203.0.113.%d", i+1), ""))
	}
	f.after(listEvery)
	if !f.Ready(b) || f.Ready(f.zone.conflict) || len(f.zone.sets) != 29 {
		t.Fatalf("one bad name held up others: %d records", len(f.zone.sets))
	}
}

// Every replica does the same work, so one often deletes what another just did.
func TestReplicasTogether(t *testing.T) {
	one, two := setup(t, false), setup(t, false)
	two.API = one.zone
	two.zone = one.zone
	hosts := []Host{host("203.0.113.1", ""), host("203.0.113.2", ""), host("203.0.113.3", "")}
	one.hosts, two.hosts = hosts, hosts
	one.step(t.Context())
	two.step(t.Context())
	one.hosts, two.hosts = hosts[:1], hosts[:1]
	for range 12 {
		one.after(listEvery)
		two.after(listEvery)
		if !one.nextTry.IsZero() || !two.nextTry.IsZero() {
			t.Fatal("a replica failed")
		}
	}
	one.want("after both cleaned up", "203-0-113-1.nats.example.com")
}

// TestRoute53 uses the real SDK against a Route 53 stand-in. README.md says how
// to start one.
func TestRoute53(t *testing.T) {
	endpoint := os.Getenv("ROUTE53_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("ROUTE53_TEST_ENDPOINT isn't set")
	}
	ctx := t.Context()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	client := route53.NewFromConfig(cfg, func(o *route53.Options) { o.BaseEndpoint = &endpoint })
	z, err := client.CreateHostedZone(ctx, &route53.CreateHostedZoneInput{Name: aws.String("example.com"),
		CallerReference: aws.String(time.Now().String())})
	if err != nil {
		t.Fatal(err)
	}
	id := strings.TrimPrefix(*z.HostedZone.Id, "/hostedzone/")
	count := func() (n int) {
		pages := route53.NewListResourceRecordSetsPaginator(client, &route53.ListResourceRecordSetsInput{HostedZoneId: &id})
		for pages.HasMorePages() {
			p, err := pages.NextPage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range p.ResourceRecordSets {
				if s.Type == types.RRTypeA {
					n++
				}
			}
		}
		return n
	}
	fresh := func(boxes bool) *fixture {
		f := setup(t, boxes)
		f.API, f.ZoneID = client, id
		f.Log = slog.New(slog.NewTextHandler(t.Output(), nil))
		return f
	}
	brokers, boxes := fresh(false), fresh(true)
	brokers.Log, boxes.Log = slog.New(slog.DiscardHandler), slog.New(slog.DiscardHandler)
	brokers.hosts = []Host{host("203.0.113.1", ""), host("203.0.113.2", "")}
	for i := range 350 { // more than one page
		boxes.hosts = append(boxes.hosts, host(fmt.Sprintf("10.0.%d.%d", i/250, i%250+1), fmt.Sprintf("site%d", i)))
	}
	brokers.step(ctx)
	boxes.step(ctx)
	if n := count(); n != 352 || !brokers.nextTry.IsZero() || !boxes.nextTry.IsZero() {
		t.Fatalf("%d records", n)
	}
	for _, f := range []*fixture{fresh(false), fresh(true)} { // after a restart
		have, err := f.list(ctx)
		if want := map[bool]int{false: 2, true: 350}[f.Boxes]; err != nil || len(have) != want {
			t.Fatalf("read back %d of %d: %v", len(have), want, err)
		}
	}
	brokers.hosts = brokers.hosts[:1]
	boxes.hosts[0].IP = netip.MustParseAddr("10.9.9.9")
	brokers.after(20 * time.Minute)
	boxes.after(20 * time.Minute)
	if n := count(); n != 351 || boxes.Ready("10-0-0-1.site0.edge.example.com") || !boxes.Ready("10-9-9-9.site0.edge.example.com") {
		t.Fatalf("%d records after changes", n)
	}
}
