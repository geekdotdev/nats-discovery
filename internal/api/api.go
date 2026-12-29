// Package api answers "where can I connect?" over HTTP.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	oidctenant "github.com/geekdotdev/oidc-tenant"
	"github.com/geekdotdev/oidc-tenant/dpop"

	"github.com/geekdotdev/nats-discovery/internal/boxes"
	"github.com/geekdotdev/nats-discovery/internal/brokers"
	"github.com/geekdotdev/nats-discovery/internal/dns"
)

// Config is everything the handler needs.
type Config struct {
	// PublicURL is the endpoint's address as browsers use it. DPoP proofs must
	// name it.
	PublicURL *url.URL
	// BrokerDomain and BoxDomain end the generated names, such as
	// 203-0-113-7.<BrokerDomain> and 192-168-1-20.<site>.<BoxDomain>.
	BrokerDomain, BoxDomain string
	// Region is this replica's own, listed first unless the caller asks for another.
	Region string
	// AllowedOrigins are the web page origins that may call from a browser.
	AllowedOrigins []string
	// AllowBearer accepts tokens that aren't bound to a key. A copied one then
	// works for anybody until it expires.
	AllowBearer bool

	// BrokerReady and BoxReady report whether a name can be resolved yet. If
	// not, the entry is given without its URL. Nil means that all can.
	BrokerReady, BoxReady func(name string) bool

	Brokers func() []brokers.Broker
	Boxes   func(tenant string) []boxes.Box
	Tokens  interface {
		Verify(string) (*oidctenant.Token, error)
	}
	Proofs *dpop.Verifier
	Log    *slog.Logger
}

type broker struct {
	Region string     `json:"region"`
	IP     netip.Addr `json:"ip"`
	URL    string     `json:"url,omitempty"` // absent until its name resolves
}

type box struct {
	Site   string `json:"site"`
	Online bool   `json:"online"`
	URL    string `json:"url,omitempty"` // absent until its name resolves
}

type answer struct {
	Brokers []broker `json:"brokers"`
	// Boxes is absent unless the caller proved who they are, and an empty list
	// if their tenant has none.
	Boxes *[]box `json:"boxes,omitempty"`
}

type handler struct{ Config }

// New returns the handler for PublicURL's path.
func New(cfg Config) http.Handler { return &handler{cfg} }

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	head := w.Header()
	head.Set("Cache-Control", "no-store")
	head.Set("X-Content-Type-Options", "nosniff")
	head.Add("Vary", "Origin")
	if o := r.Header.Get("Origin"); o != "" && slices.Contains(h.AllowedOrigins, o) {
		head.Set("Access-Control-Allow-Origin", o)
		if r.Method == http.MethodOptions {
			head.Set("Access-Control-Allow-Methods", "GET")
			head.Set("Access-Control-Allow-Headers", "Authorization, DPoP")
			head.Set("Access-Control-Max-Age", "600")
		}
	}
	switch r.Method {
	case http.MethodOptions:
		w.WriteHeader(http.StatusNoContent)
		return
	case http.MethodGet:
	default:
		head.Set("Allow", "GET, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	out := answer{Brokers: h.brokers(r.URL.Query().Get("region"))}
	if r.Header.Get("Authorization") != "" {
		// A refused token gets the public part, and the reason goes only to the
		// log: an error here would say something about a tenant.
		if tenant, err := h.tenant(r); err != nil {
			h.Log.Warn("token refused", "error", err)
		} else {
			list := h.boxes(tenant)
			out.Boxes = &list
		}
	}
	head.Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// tenant returns the caller's tenant, taken only from their verified token.
func (h *handler) tenant(r *http.Request) (string, error) {
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 {
		return "", errors.New("more than one Authorization header")
	}
	scheme, raw, _ := strings.Cut(auth[0], " ")
	token, err := h.Tokens.Verify(raw)
	if err != nil {
		return "", err
	}
	key := token.KeyThumbprint()
	switch {
	case strings.EqualFold(scheme, "DPoP") && key != "":
		proof := r.Header.Values("DPoP")
		if len(proof) != 1 {
			return "", errors.New("want exactly one DPoP header")
		}
		err = h.Proofs.Verify(proof[0], dpop.Request{
			Method: r.Method, URL: h.PublicURL.String(), AccessToken: raw, KeyThumbprint: key})
		return token.Realm, err
	case strings.EqualFold(scheme, "Bearer") && key == "" && h.AllowBearer:
		return token.Realm, nil
	case key == "":
		return "", errors.New("the token isn't bound to a key")
	default:
		return "", errors.New("a token bound to a key needs the DPoP scheme and a proof")
	}
}

// brokers lists the preferred region first, then the others, and shuffles
// within each to spread the load. Clients must keep the order.
func (h *handler) brokers(prefer string) []broker {
	list := h.Brokers()
	if !slices.ContainsFunc(list, func(b brokers.Broker) bool { return b.Region == prefer }) {
		prefer = h.Region
	}
	rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	slices.SortStableFunc(list, func(a, b brokers.Broker) int {
		if (a.Region == prefer) != (b.Region == prefer) {
			if a.Region == prefer {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Region, b.Region)
	})
	out := make([]broker, 0, len(list))
	for _, b := range list {
		out = append(out, broker{b.Region, b.IP, link("wss://", dns.Host{IP: b.IP}.Name(h.BrokerDomain), h.BrokerReady)})
	}
	return out
}

func (h *handler) boxes(tenant string) []box {
	out := []box{}
	for _, b := range h.Boxes(tenant) {
		out = append(out, box{b.Site, b.Online, link("https://", dns.Host{IP: b.IP, Site: b.Site}.Name(h.BoxDomain), h.BoxReady)})
	}
	return out
}

func link(scheme, name string, ready func(string) bool) string {
	if ready != nil && !ready(name) {
		return ""
	}
	return scheme + name
}

// ProofAge is how old a DPoP proof may be.
const ProofAge = time.Minute
