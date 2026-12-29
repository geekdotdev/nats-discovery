// Command nats-discovery tells browsers and edge boxes where they can connect:
// to which NATS brokers, and for a logged-in user, to which of their own
// tenant's boxes.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	oidctenant "github.com/geekdotdev/oidc-tenant"
	"github.com/geekdotdev/oidc-tenant/dpop"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/geekdotdev/nats-discovery/internal/api"
	"github.com/geekdotdev/nats-discovery/internal/boxes"
	"github.com/geekdotdev/nats-discovery/internal/brokers"
	"github.com/geekdotdev/nats-discovery/internal/dns"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := loadConfig(os.Getenv)
	if err == nil {
		var l net.Listener
		if l, err = net.Listen("tcp", cfg.listen); err == nil {
			err = run(ctx, cfg, l, log)
		}
	}
	if err != nil {
		log.Error("stopped", "error", err)
		os.Exit(1)
	}
}

// run serves on l until ctx ends.
func run(ctx context.Context, cfg config, l net.Listener, log *slog.Logger) error {
	defer l.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tokens, err := oidctenant.New(ctx, oidctenant.Config{
		ProviderURL:    cfg.providerURL,
		RealmExtractor: cfg.extractor,
		KnownRealm:     func(realm string) bool { return cfg.tenants[realm] },
		Audiences:      cfg.audiences,
	})
	if err != nil {
		return err
	}

	// Two logins, because brokers announce themselves only in the system account.
	system, err := connect(cfg, cfg.natsSystemCreds, "nats-discovery system")
	if err != nil {
		return fmt.Errorf("system account: %w", err)
	}
	defer system.Close()
	own, err := connect(cfg, cfg.natsCreds, "nats-discovery")
	if err != nil {
		return fmt.Errorf("discovery account: %w", err)
	}
	defer own.Close()

	live, err := brokers.Watch(ctx, system, log)
	if err != nil {
		return err
	}
	js, err := jetstream.New(own)
	if err != nil {
		return err
	}
	starting, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	kv, err := boxes.Bucket(starting, js, cfg.bucket, cfg.bucketReplicas)
	if err != nil {
		return err
	}
	known, err := boxes.Watch(ctx, own, kv, func(t string) bool { return cfg.tenants[t] }, log)
	if err != nil {
		return err
	}
	for t := range cfg.tenants {
		go func() {
			if err := tokens.Preload(t); err != nil {
				log.Warn("could not fetch a tenant's keys yet", "tenant", t, "error", err)
			}
		}()
	}

	brokerReady, boxReady, err := keepRecords(ctx, cfg, live, known, log)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle(cfg.publicURL.Path, api.New(api.Config{
		PublicURL: cfg.publicURL, BrokerDomain: cfg.brokerDomain, BoxDomain: cfg.boxDomain,
		BrokerReady: brokerReady, BoxReady: boxReady,
		Region: cfg.region, AllowedOrigins: cfg.allowedOrigins, AllowBearer: cfg.allowBearer,
		Brokers: live.List, Boxes: known.List, Tokens: tokens, Proofs: dpop.New(api.ProofAge), Log: log,
	}))
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	// Ready once there is a broker to hand out. It stays ready if NATS goes away,
	// because the last answer is better than none.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if len(live.List()) == 0 {
			http.Error(w, "no brokers known", http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 32 << 10}
	context.AfterFunc(ctx, func() {
		wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(wait)
	})
	log.Info("ready to serve", "address", l.Addr().String(), "tenants", len(cfg.tenants))
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// keepRecords starts updating Route 53 for each zone that is configured. The
// functions it returns say whether a name resolves yet; one is nil if its zone
// isn't configured.
func keepRecords(ctx context.Context, cfg config, live *brokers.Registry, known *boxes.Registry, log *slog.Logger) (brokerReady, boxReady func(string) bool, err error) {
	if cfg.brokerZone == "" && cfg.boxZone == "" {
		return nil, nil, nil
	}
	// Route 53 is global, but the SDK insists on a region.
	aws, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("us-east-1"))
	if err != nil {
		return nil, nil, fmt.Errorf("AWS settings: %w", err)
	}
	client := route53.NewFromConfig(aws)
	start := func(c dns.Config) func(string) bool {
		c.API, c.Log = client, log
		r := dns.New(c)
		go r.Run(ctx)
		log.Info("keeping Route 53 records", "domain", c.Domain, "zone", c.ZoneID)
		return r.Ready
	}
	if cfg.brokerZone != "" {
		brokerReady = start(dns.Config{ZoneID: cfg.brokerZone, Domain: cfg.brokerDomain, Hosts: func() []dns.Host {
			var out []dns.Host
			for _, b := range live.List() {
				out = append(out, dns.Host{IP: b.IP})
			}
			return out
		}})
	}
	if cfg.boxZone != "" {
		boxReady = start(dns.Config{ZoneID: cfg.boxZone, Domain: cfg.boxDomain, Boxes: true, Hosts: func() []dns.Host {
			var out []dns.Host
			for _, b := range known.All() {
				out = append(out, dns.Host{IP: b.IP, Site: b.Site})
			}
			return out
		}})
	}
	return brokerReady, boxReady, nil
}

func connect(cfg config, creds, name string) (*nats.Conn, error) {
	opts := []nats.Option{nats.Name(name), nats.UserCredentials(creds), nats.MaxReconnects(-1), nats.Timeout(5 * time.Second),
		// Without this, two refused logins in a row would end the connection for good.
		nats.IgnoreAuthErrorAbort()}
	if cfg.natsCA != "" {
		opts = append(opts, nats.RootCAs(cfg.natsCA))
	}
	return nats.Connect(cfg.natsURL, opts...)
}
