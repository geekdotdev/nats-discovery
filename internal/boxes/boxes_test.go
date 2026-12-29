package boxes

import (
	"log/slog"
	"reflect"
	"testing"
	"time"
)

func setup() (*Registry, *time.Time) {
	now := time.Unix(1_800_000_000, 0)
	r := newRegistry(func(t string) bool { return t == "acme" || t == "globex" }, slog.New(slog.DiscardHandler))
	r.now = func() time.Time { return now }
	return r, &now
}

func TestAccept(t *testing.T) {
	r, _ := setup()
	key, value, err := r.accept("tenant.acme.discovery.box.site1", []byte(`{"ip":"192.168.1.20","tenant":"globex","site":"other"}`))
	if err != nil || key != "acme.site1" || string(value) != `{"ip":"192.168.1.20"}` {
		t.Fatalf("got %q %s %v", key, value, err)
	}
	for name, m := range map[string][2]string{
		"unknown tenant":   {"tenant.other.discovery.box.site1", `{"ip":"10.0.0.1"}`},
		"bad site":         {"tenant.acme.discovery.box.Site_1", `{"ip":"10.0.0.1"}`},
		"extra token":      {"tenant.acme.discovery.box.a.b", `{"ip":"10.0.0.1"}`},
		"public address":   {"tenant.acme.discovery.box.site1", `{"ip":"203.0.113.9"}`},
		"loopback":         {"tenant.acme.discovery.box.site1", `{"ip":"127.0.0.1"}`},
		"cloud metadata":   {"tenant.acme.discovery.box.site1", `{"ip":"169.254.169.254"}`},
		"IPv6":             {"tenant.acme.discovery.box.site1", `{"ip":"fd00::1"}`},
		"IPv4 inside IPv6": {"tenant.acme.discovery.box.site1", `{"ip":"::ffff:10.0.0.1"}`},
		"no address":       {"tenant.acme.discovery.box.site1", `{}`},
		"not JSON":         {"tenant.acme.discovery.box.site1", `10.0.0.1`},
	} {
		if key, _, err := r.accept(m[0], []byte(m[1])); err == nil {
			t.Errorf("%s: accepted as %q", name, key)
		}
	}
}

func TestListIsPerTenant(t *testing.T) {
	r, now := setup()
	put := func(key, ip string) { r.apply(key, []byte(`{"ip":"`+ip+`"}`), *now, true) }
	put("acme.site2", "10.0.0.2")
	put("acme.site1", "10.0.0.1")
	put("globex.site9", "10.0.0.9")
	check := func(when, tenant string, want ...string) {
		t.Helper()
		got := []string{}
		for _, b := range r.List(tenant) {
			s := b.Site + " " + b.IP.String()
			if !b.Online {
				s += " offline"
			}
			got = append(got, s)
		}
		if want == nil {
			want = []string{}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %q, want %q", when, got, want)
		}
	}
	check("own boxes", "acme", "site1 10.0.0.1", "site2 10.0.0.2")
	check("own boxes", "globex", "site9 10.0.0.9")
	check("no such tenant", "nobody")
	check("no tenant", "")
	r.apply("acme.site2", nil, *now, false)
	check("after a delete", "acme", "site1 10.0.0.1")
	*now = now.Add(OnlineFor + time.Second)
	put("acme.site1", "10.0.0.7")
	check("moved to a new address", "acme", "site1 10.0.0.7")
	r.apply("acme.site1", []byte(`{"ip":"10.0.0.1"}`), now.Add(-time.Minute), true)
	check("a stored address arriving late", "acme", "site1 10.0.0.7")
	check("gone quiet", "globex", "site9 10.0.0.9 offline")
	*now = now.Add(KeepFor)
	check("a day later", "globex")
}
