package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	oidctenant "github.com/geekdotdev/oidc-tenant"
	"github.com/geekdotdev/oidc-tenant/dpop"
	"github.com/golang-jwt/jwt/v5"

	"github.com/geekdotdev/nats-discovery/internal/boxes"
	"github.com/geekdotdev/nats-discovery/internal/brokers"
)

// tokens stands in for real verification: "bound" and "plain" are valid.
type tokens struct{}

func (tokens) Verify(raw string) (*oidctenant.Token, error) {
	switch raw {
	case "bound":
		return &oidctenant.Token{Realm: "acme", Claims: jwt.MapClaims{"cnf": map[string]any{"jkt": "x"}}}, nil
	case "plain":
		return &oidctenant.Token{Realm: "acme", Claims: jwt.MapClaims{}}, nil
	}
	return nil, errors.New("bad token")
}

func server(change func(*Config)) http.Handler {
	u, _ := url.Parse("https://app.example.com/api/endpoints")
	c := Config{PublicURL: u, BrokerDomain: "nats.example.com", BoxDomain: "edge.example.com", Region: "us",
		AllowedOrigins: []string{"https://app.example.com"}, Tokens: tokens{}, Proofs: dpop.New(0), Log: slog.New(slog.DiscardHandler),
		Brokers: func() []brokers.Broker {
			var out []brokers.Broker
			for _, b := range [][2]string{{"ap", "203.0.113.5"}, {"eu", "203.0.113.3"}, {"eu", "203.0.113.4"}, {"us", "203.0.113.1"}, {"us", "203.0.113.2"}} {
				out = append(out, brokers.Broker{Region: b[0], IP: netip.MustParseAddr(b[1])})
			}
			return out
		},
		Boxes: func(tenant string) []boxes.Box {
			return []boxes.Box{{Site: tenant + "-site", IP: netip.MustParseAddr("192.168.1.20"), Online: true}}
		}}
	if change != nil {
		change(&c)
	}
	return New(c)
}

func get(t *testing.T, h http.Handler, target string, headers ...string) (*httptest.ResponseRecorder, answer) {
	t.Helper()
	r := httptest.NewRequest("GET", target, nil)
	for i := 0; i < len(headers); i += 2 {
		r.Header.Add(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var a answer
	if w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
		t.Fatal(err)
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("the answer may be cached")
	}
	return w, a
}

func TestRegionOrder(t *testing.T) {
	h := server(nil)
	first := map[string]bool{}
	for target, want := range map[string]string{
		"/": "us us ap eu eu", "/?region=eu": "eu eu ap us us", "/?region=nowhere": "us us ap eu eu",
	} {
		for range 50 {
			_, a := get(t, h, target)
			var got []string
			for _, b := range a.Brokers {
				got = append(got, b.Region)
			}
			if strings.Join(got, " ") != want {
				t.Fatalf("%s: got %v, want %s", target, got, want)
			}
			first[a.Brokers[0].URL] = true
		}
	}
	if len(first) != 4 {
		t.Fatalf("brokers of a region aren't shuffled: %v", first)
	}
	if !first["wss://203-0-113-1.nats.example.com"] {
		t.Fatalf("unexpected names: %v", first)
	}
}

func TestWhoSeesBoxes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bearer  bool // AllowBearer
		headers []string
		want    bool
	}{
		{"no token", false, nil, false},
		{"bad token", true, []string{"Authorization", "Bearer nope"}, false},
		{"plain token", false, []string{"Authorization", "Bearer plain"}, false},
		{"plain token, allowed", true, []string{"Authorization", "Bearer plain"}, true},
		{"plain token as DPoP", true, []string{"Authorization", "DPoP plain"}, false},
		{"bound token as Bearer", true, []string{"Authorization", "Bearer bound"}, false},
		{"bound token, no proof", true, []string{"Authorization", "DPoP bound"}, false},
		{"bound token, bad proof", true, []string{"Authorization", "DPoP bound", "DPoP", "a.b.c"}, false},
		{"two proofs", true, []string{"Authorization", "DPoP bound", "DPoP", "a.b.c", "DPoP", "a.b.c"}, false},
		{"two tokens", true, []string{"Authorization", "Bearer plain", "Authorization", "Bearer plain"}, false},
		{"other scheme", true, []string{"Authorization", "Basic plain"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, a := get(t, server(func(c *Config) { c.AllowBearer = tc.bearer }), "/?tenant=globex", tc.headers...)
			if len(a.Brokers) != 5 {
				t.Fatal("brokers are missing")
			}
			if (a.Boxes != nil) != tc.want {
				t.Fatalf("boxes: %s", w.Body)
			}
			if tc.want && (*a.Boxes)[0].URL != "https://192-168-1-20.acme-site.edge.example.com" {
				t.Fatalf("boxes: %s", w.Body)
			}
		})
	}
}

func TestNoBoxesIsAnEmptyList(t *testing.T) {
	w, _ := get(t, server(func(c *Config) {
		c.AllowBearer, c.Boxes = true, func(string) []boxes.Box { return nil }
	}), "/", "Authorization", "Bearer plain")
	if !strings.Contains(w.Body.String(), `"boxes":[]`) {
		t.Fatalf("got %s", w.Body)
	}
}

func TestNamesThatDoNotResolveYet(t *testing.T) {
	w, a := get(t, server(func(c *Config) {
		c.AllowBearer = true
		c.BrokerReady = func(name string) bool { return name == "203-0-113-1.nats.example.com" }
		c.BoxReady = func(string) bool { return false }
	}), "/", "Authorization", "Bearer plain")
	for _, b := range a.Brokers {
		if (b.URL != "") != (b.IP.String() == "203.0.113.1") {
			t.Fatalf("got %s", w.Body)
		}
	}
	if len(a.Brokers) != 5 || len(*a.Boxes) != 1 || strings.Contains(w.Body.String(), "https://") {
		t.Fatalf("got %s", w.Body)
	}
}

func TestCORSAndMethods(t *testing.T) {
	h := server(nil)
	for _, tc := range []struct {
		method, origin string
		code           int
		allowed        bool
	}{
		{"OPTIONS", "https://app.example.com", 204, true},
		{"OPTIONS", "https://evil.example", 204, false},
		{"GET", "https://app.example.com", 200, true},
		{"GET", "https://app.example.com.evil.example", 200, false},
		{"POST", "https://app.example.com", 405, true},
	} {
		r := httptest.NewRequest(tc.method, "/", nil)
		r.Header.Set("Origin", tc.origin)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		got := w.Header().Get("Access-Control-Allow-Origin")
		if w.Code != tc.code || (got == tc.origin) != tc.allowed || (!tc.allowed && got != "") {
			t.Errorf("%s from %s: %d, allowed %q", tc.method, tc.origin, w.Code, got)
		}
	}
}
