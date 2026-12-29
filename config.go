package main

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	oidctenant "github.com/geekdotdev/oidc-tenant"

	"github.com/geekdotdev/nats-discovery/internal/boxes"
)

// config comes from environment variables; README.md describes each.
type config struct {
	listen          string
	publicURL       *url.URL
	allowedOrigins  []string
	brokerDomain    string
	boxDomain       string
	region          string
	natsURL         string
	natsCA          string
	natsCreds       string
	natsSystemCreds string
	bucket          string
	bucketReplicas  int
	providerURL     string
	extractor       oidctenant.RealmExtractor
	audiences       []string
	tenants         map[string]bool
	allowBearer     bool
}

func loadConfig(getenv func(string) string) (config, error) {
	var errs []error
	get := func(key, fallback string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		if fallback == "" {
			errs = append(errs, fmt.Errorf("%s is required", key))
		}
		return fallback
	}
	c := config{
		listen:          get("LISTEN", ":8080"),
		allowedOrigins:  split(getenv("ALLOWED_ORIGINS")),
		brokerDomain:    get("BROKER_DOMAIN", ""),
		boxDomain:       get("BOX_DOMAIN", ""),
		region:          strings.TrimSpace(getenv("REGION")),
		natsURL:         get("NATS_URL", ""),
		natsCA:          getenv("NATS_CA"),
		natsCreds:       get("NATS_CREDS", ""),
		natsSystemCreds: get("NATS_SYSTEM_CREDS", ""),
		bucket:          get("BUCKET", "edge-boxes"),
		providerURL:     get("OIDC_PROVIDER_URL", ""),
		extractor:       oidctenant.RealmExtractor(get("OIDC_REALM_EXTRACTOR", string(oidctenant.RealmExtractorTrailingToken))),
		audiences:       split(get("OIDC_AUDIENCES", "")),
		tenants:         map[string]bool{},
	}
	u, err := url.Parse(get("PUBLIC_URL", ""))
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.Path == "" || u.RawQuery != "" || u.Fragment != "" {
		errs = append(errs, errors.New("PUBLIC_URL must be a full URL with a path, such as https://app.example.com/api/endpoints"))
	}
	c.publicURL = u
	if c.bucketReplicas, err = strconv.Atoi(get("BUCKET_REPLICAS", "3")); err != nil {
		errs = append(errs, errors.New("BUCKET_REPLICAS must be a number"))
	}
	if c.allowBearer, err = strconv.ParseBool(get("ALLOW_BEARER_TOKENS", "false")); err != nil {
		errs = append(errs, errors.New("ALLOW_BEARER_TOKENS must be true or false"))
	}
	for _, t := range split(get("TENANTS", "")) {
		if !boxes.ValidName(t) {
			errs = append(errs, fmt.Errorf("TENANTS: %q must be lowercase letters, digits and hyphens", t))
		}
		c.tenants[t] = true
	}
	return c, errors.Join(errs...)
}

func split(s string) []string {
	var out []string
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
