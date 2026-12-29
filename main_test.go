package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/geekdotdev/oidc-tenant/dpop"
	"github.com/golang-jwt/jwt/v5"
	natsjwt "github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

type account struct {
	key  nkeys.KeyPair
	pub  string
	name string
}

func newAccount(name string) account {
	k := must(nkeys.CreateAccount())
	return account{k, must(k.PublicKey()), name}
}

// creds writes a login for the account that may only publish and subscribe to
// the given subjects.
func (a account) creds(t *testing.T, name string, pub, sub []string) string {
	t.Helper()
	k := must(nkeys.CreateUser())
	c := natsjwt.NewUserClaims(must(k.PublicKey()))
	c.Name = name
	c.Pub.Allow.Add(pub...)
	c.Sub.Allow.Add(sub...)
	f := filepath.Join(t.TempDir(), name+".creds")
	body := must(natsjwt.FormatUserConfig(must(c.Encode(a.key)), must(k.Seed())))
	if err := os.WriteFile(f, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

type cloud struct {
	brokers  []*server.Server
	leafPort int
	sys, own account
	tenants  map[string]account
}

func startServer(t *testing.T, o *server.Options) *server.Server {
	t.Helper()
	o.Host, o.NoSigs, o.NoLog = "127.0.0.1", true, true
	s, err := server.NewServer(o)
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	return s
}

func freePort(t *testing.T) int {
	t.Helper()
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startCloud runs three brokers in operator mode. Each tenant account exports
// its boxes' heartbeats, and the discovery account imports them as README.md
// describes.
func startCloud(t *testing.T, tenants ...string) *cloud {
	op := must(nkeys.CreateOperator())
	c := &cloud{sys: newAccount("SYS"), own: newAccount("DISCOVERY"), tenants: map[string]account{}}
	resolver := &server.MemAccResolver{}
	add := func(a account, change func(*natsjwt.AccountClaims)) {
		claims := natsjwt.NewAccountClaims(a.pub)
		claims.Name = a.name
		if change != nil {
			change(claims)
		}
		if err := resolver.Store(a.pub, must(claims.Encode(op))); err != nil {
			t.Fatal(err)
		}
	}
	add(c.sys, nil)
	var imports natsjwt.Imports
	for _, name := range tenants {
		a := newAccount(name)
		c.tenants[name] = a
		add(a, func(cl *natsjwt.AccountClaims) {
			cl.Exports.Add(&natsjwt.Export{Subject: "discovery.box.*", Type: natsjwt.Stream})
		})
		imports.Add(&natsjwt.Import{Account: a.pub, Subject: "discovery.box.*", Type: natsjwt.Stream,
			LocalSubject: natsjwt.RenamingSubject("tenant." + name + ".discovery.box.*")})
	}
	add(c.own, func(cl *natsjwt.AccountClaims) {
		cl.Imports = imports
		cl.Limits.JetStreamLimits = natsjwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: 64 << 20, Streams: -1, Consumer: -1}
	})

	oc := natsjwt.NewOperatorClaims(must(op.PublicKey()))
	oc.SystemAccount = c.sys.pub
	opClaims := must(natsjwt.DecodeOperatorClaims(must(oc.Encode(op))))
	routes := []*url.URL{}
	ports := []int{}
	for range 3 {
		p := freePort(t)
		ports = append(ports, p)
		routes = append(routes, must(url.Parse(fmt.Sprintf("nats://127.0.0.1:%d", p))))
	}
	for i := range 3 {
		o := &server.Options{ServerName: fmt.Sprintf("b%d", i+1), Port: -1, Routes: routes,
			Tags:             natsjwt.TagList{fmt.Sprintf("ip:203.0.113.%d", i+1)},
			TrustedOperators: []*natsjwt.OperatorClaims{opClaims}, SystemAccount: c.sys.pub, AccountResolver: resolver,
			JetStream: true, StoreDir: t.TempDir()}
		o.Cluster.Name, o.Cluster.Host, o.Cluster.Port = "us-east", "127.0.0.1", ports[i]
		if i == 1 {
			o.LeafNode.Host, o.LeafNode.Port = "127.0.0.1", freePort(t)
			c.leafPort = o.LeafNode.Port
		}
		c.brokers = append(c.brokers, startServer(t, o))
	}
	eventually(t, "a JetStream leader", func() bool {
		return slices.ContainsFunc(c.brokers, func(s *server.Server) bool { return s.JetStreamIsLeader() }) &&
			!slices.ContainsFunc(c.brokers, func(s *server.Server) bool { return !s.JetStreamIsCurrent() })
	})
	return c
}

// startBox runs a tenant's box: a NATS leaf that may report only for its site.
func (c *cloud) startBox(t *testing.T, tenant, site string) *nats.Conn {
	t.Helper()
	creds := c.tenants[tenant].creds(t, tenant+"-"+site, []string{"discovery.box." + site}, []string{"nothing"})
	o := &server.Options{ServerName: tenant + "-" + site, Port: -1}
	o.LeafNode.ReconnectInterval = 200 * time.Millisecond
	o.LeafNode.Remotes = []*server.RemoteLeafOpts{{Credentials: creds,
		URLs: []*url.URL{must(url.Parse(fmt.Sprintf("nats-leaf://127.0.0.1:%d", c.leafPort)))}}}
	s := startServer(t, o)
	eventually(t, "the leaf link of "+site, func() bool { return s.NumLeafNodes() == 1 })
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// login stands in for Keycloak and one browser.
type login struct {
	idp    *httptest.Server
	key    *rsa.PrivateKey
	device ed25519.PrivateKey
}

func newLogin(t *testing.T) *login {
	l := &login{key: must(rsa.GenerateKey(rand.Reader, 2048))}
	_, l.device, _ = ed25519.GenerateKey(rand.Reader)
	b64 := base64.RawURLEncoding.EncodeToString
	l.idp = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{"kty": "RSA", "kid": "k", "use": "sig",
			"alg": "RS256", "n": b64(l.key.N.Bytes()), "e": b64(big.NewInt(int64(l.key.E)).Bytes())}}})
	}))
	t.Cleanup(l.idp.Close)
	return l
}

func (l *login) token(realm string) string {
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{"iss": l.idp.URL + "/realms/" + realm, "aud": "discovery",
		"exp": time.Now().Add(time.Hour).Unix(),
		"cnf": map[string]string{"jkt": dpop.Thumbprint(l.device.Public().(ed25519.PublicKey))}})
	tok.Header["kid"] = "k"
	return must(tok.SignedString(l.key))
}

func (l *login) proof(url, token string) string {
	b64 := base64.RawURLEncoding.EncodeToString
	ath := sha256.Sum256([]byte(token))
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"jti": rand.Text(), "htm": "GET", "htu": url,
		"iat": time.Now().Unix(), "ath": b64(ath[:])})
	tok.Header["typ"] = "dpop+jwt"
	tok.Header["jwk"] = map[string]string{"kty": "OKP", "crv": "Ed25519", "x": b64(l.device.Public().(ed25519.PublicKey))}
	return must(tok.SignedString(l.device))
}

func TestEndToEnd(t *testing.T) {
	c := startCloud(t, "acme", "globex")
	l := newLogin(t)
	const public = "https://app.example.com/api/endpoints"

	// The least each login needs; README.md lists the same.
	system := c.sys.creds(t, "system", []string{"$SYS.REQ.SERVER.PING"},
		[]string{"$SYS.SERVER.*.STATSZ", "$SYS.SERVER.*.LAMEDUCK", "$SYS.SERVER.*.SHUTDOWN", "_INBOX.>"})
	own := c.own.creds(t, "own", []string{"$JS.API.>", "$JS.FC.>", "$KV.edge-boxes.>"},
		[]string{"tenant.*.discovery.box.*", "_INBOX.>"})

	start := func() string {
		env := map[string]string{"PUBLIC_URL": public, "BROKER_DOMAIN": "nats.example.com", "BOX_DOMAIN": "edge.example.com",
			"NATS_URL": c.brokers[0].ClientURL(), "NATS_CREDS": own, "NATS_SYSTEM_CREDS": system,
			"OIDC_PROVIDER_URL": l.idp.URL, "OIDC_AUDIENCES": "discovery", "TENANTS": "acme, globex"}
		cfg, err := loadConfig(func(k string) string { return env[k] })
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		ln := must(net.Listen("tcp", "127.0.0.1:0"))
		ended := make(chan error, 1)
		go func() { ended <- run(ctx, cfg, ln, slog.New(slog.NewTextHandler(t.Output(), nil))) }()
		t.Cleanup(func() {
			cancel()
			if err := <-ended; err != nil {
				t.Error(err)
			}
		})
		return "http://" + ln.Addr().String()
	}
	type answer struct {
		Brokers []struct{ Region, IP, URL string }
		Boxes   *[]struct {
			Site, URL string
			Online    bool
		}
	}
	ask := func(base, realm, query string) answer {
		t.Helper()
		r := must(http.NewRequest("GET", base+"/api/endpoints"+query, nil))
		if realm != "" {
			tok := l.token(realm)
			r.Header.Set("Authorization", "DPoP "+tok)
			r.Header.Set("DPoP", l.proof(public, tok))
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var a answer
		if err := json.NewDecoder(res.Body).Decode(&a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	sites := func(a answer) string {
		if a.Boxes == nil {
			return "hidden"
		}
		out := []string{}
		for _, b := range *a.Boxes {
			out = append(out, fmt.Sprint(b.URL, " ", b.Online))
		}
		return strings.Join(out, ",")
	}

	one, two := start(), start()
	for _, s := range []string{one, two} {
		eventually(t, "all three brokers", func() bool { return len(ask(s, "", "").Brokers) == 3 })
	}
	if a := ask(one, "", ""); sites(a) != "hidden" || a.Brokers[0].Region != "us-east" || !strings.HasPrefix(a.Brokers[0].URL, "wss://203-0-113-") {
		t.Fatalf("without a login: %+v", a)
	}
	if got := sites(ask(one, "acme", "")); got != "" {
		t.Fatalf("before any box reports: %q", got)
	}

	acme, globex := c.startBox(t, "acme", "site1"), c.startBox(t, "globex", "site9")
	const acmeBox, globexBox = "https://192-168-1-20.site1.edge.example.com true", "https://10-0-0-9.site9.edge.example.com true"
	eventually(t, "both boxes on both replicas", func() bool {
		// A box may not report for a site that isn't its own.
		_ = acme.Publish("discovery.box.site9", []byte(`{"ip":"10.6.6.6"}`))
		_ = acme.Publish("discovery.box.site2", []byte(`{"ip":"10.6.6.6"}`))
		_ = acme.Publish("discovery.box.site1", []byte(`{"ip":"192.168.1.20"}`))
		_ = globex.Publish("discovery.box.site9", []byte(`{"ip":"10.0.0.9"}`))
		return sites(ask(one, "acme", "")) == acmeBox && sites(ask(two, "acme", "")) == acmeBox &&
			sites(ask(one, "globex", "")) == globexBox && sites(ask(two, "globex", "")) == globexBox
	})
	if got := sites(ask(one, "globex", "?tenant=acme&account=acme&realm=acme")); got != globexBox {
		t.Fatalf("naming another tenant gave %q", got)
	}
	if got := sites(ask(one, "stranger", "")); got != "hidden" {
		t.Fatalf("an unknown tenant got %q", got)
	}

	c.brokers[2].Shutdown()
	eventually(t, "the stopped broker to go", func() bool { return len(ask(one, "", "").Brokers) == 2 })
	eventually(t, "a new address with a broker down", func() bool {
		_ = acme.Publish("discovery.box.site1", []byte(`{"ip":"192.168.1.77"}`))
		return strings.HasPrefix(sites(ask(one, "acme", "")), "https://192-168-1-77.site1.") &&
			strings.HasPrefix(sites(ask(two, "acme", "")), "https://192-168-1-77.site1.")
	})
	// A new replica hasn't heard any heartbeat, so this comes from the bucket.
	three := start()
	eventually(t, "a restarted replica to answer", func() bool {
		return strings.HasPrefix(sites(ask(three, "acme", "")), "https://192-168-1-77.site1.") &&
			sites(ask(three, "globex", "")) == globexBox
	})

	// With NATS gone, keep giving the last answer.
	c.brokers[0].Shutdown()
	c.brokers[1].Shutdown()
	time.Sleep(time.Second)
	if a := ask(one, "acme", ""); len(a.Brokers) == 0 || sites(a) == "hidden" || sites(a) == "" {
		t.Fatalf("without NATS: %+v", a)
	}
}

func TestLoadConfig(t *testing.T) {
	good := map[string]string{"PUBLIC_URL": "https://app.example.com/api/endpoints", "BROKER_DOMAIN": "n", "BOX_DOMAIN": "e",
		"NATS_URL": "nats://n", "NATS_CREDS": "a", "NATS_SYSTEM_CREDS": "b", "OIDC_PROVIDER_URL": "https://id", "OIDC_AUDIENCES": "discovery", "TENANTS": "acme"}
	c, err := loadConfig(func(k string) string { return good[k] })
	if err != nil || c.allowBearer || c.bucketReplicas != 3 || !c.tenants["acme"] {
		t.Fatalf("got %+v, %v", c, err)
	}
	for k, v := range map[string]string{"PUBLIC_URL": "https://app.example.com", "TENANTS": "Acme.Inc", "OIDC_AUDIENCES": "",
		"BUCKET_REPLICAS": "x", "BROKER_DOMAIN": "site1.E.", "ALLOW_BEARER_TOKENS": "maybe", "NATS_URL": ""} {
		if _, err := loadConfig(func(key string) string {
			if key == k {
				return v
			}
			return good[key]
		}); err == nil {
			t.Errorf("%s=%q was accepted", k, v)
		}
	}
}
