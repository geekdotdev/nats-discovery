# nats-discovery

Answers "where can I connect?" for browsers and edge boxes: which NATS brokers are up,
and, for a logged-in user, where their own tenant's boxes are.

**Status: first version.** It returns names but doesn't create their DNS records yet.

```text
GET /api/endpoints
```

```json
{
  "brokers": [
    { "region": "us-east", "ip": "203.0.113.7", "url": "wss://203-0-113-7.nats.example.com" }
  ],
  "boxes": [
    { "site": "site1", "online": true, "url": "https://192-168-1-20.site1.edge.example.com" }
  ]
}
```

- **`brokers`** is public. This replica's region comes first, or the one in `?region=`.
  Brokers are shuffled within a region, so clients should keep the order (`noRandomize`).
- **`boxes`** appears only with a valid access token, and holds only that tenant's boxes.
  The tenant is the realm that issued the token. Nothing in the request can change it.
- A refused token gets the public answer, and the reason goes to the log.
- Send tokens as `Authorization: DPoP <token>` with a `DPoP` proof for `PUBLIC_URL`.

## Where the answers come from

**Brokers** announce themselves in the system account every 10 seconds. Give each one its
public address as a tag; without a tag it isn't listed:

```text
server_tags: ["ip:203.0.113.7"]
cluster { name: us-east }        # the region
```

A broker is removed when it says it is stopping, or after 30 seconds of silence. If this
service loses NATS, it keeps giving its last answer.

**Boxes** publish their private IPv4 address every 30 seconds, in their own tenant's
account. After 90 seconds of silence a box is listed as offline, and after a day not at
all. Every replica hears these directly. The KV bucket only lets a restarted one catch up.

```text
discovery.box.<site>    {"ip":"192.168.1.20"}
```

## NATS setup

1. Each tenant's account exports the stream `discovery.box.*`.
2. The discovery account imports it from each one as `tenant.<tenant>.discovery.box.*`.
   **This is what names the tenant,** so a box can't claim another one. `<tenant>` is the
   realm's name.
3. A box's login may publish only `discovery.box.<its site>`.
4. Site names must be unique across all tenants, because they are in the hostnames.

The service uses two logins, and needs only these permissions:

| Login | Publish | Subscribe |
|---|---|---|
| System account | `$SYS.REQ.SERVER.PING` | `$SYS.SERVER.*.STATSZ`, `$SYS.SERVER.*.LAMEDUCK`, `$SYS.SERVER.*.SHUTDOWN`, `_INBOX.>` |
| Discovery account, with JetStream | `$JS.API.>`, `$JS.FC.>`, `$KV.edge-boxes.>` | `tenant.*.discovery.box.*`, `_INBOX.>` |

## Settings

| Variable | |
|---|---|
| `PUBLIC_URL` | Required. This endpoint as browsers use it, such as `https://app.example.com/api/endpoints` |
| `BROKER_DOMAIN`, `BOX_DOMAIN` | Required. The ends of the generated names |
| `TENANTS` | Required. Realm names, separated by commas |
| `OIDC_PROVIDER_URL` | Required. Keycloak's base URL |
| `OIDC_AUDIENCES` | Required. Accepted `aud` values. Keycloak adds one to access tokens with an audience mapper |
| `OIDC_REALM_EXTRACTOR` | Where the realm is in `iss`: `TRAILING-TOKEN` (default), `SUBDOMAIN` or `TENANT-ID` |
| `NATS_URL` | Required |
| `NATS_CREDS`, `NATS_SYSTEM_CREDS` | Required. Credentials files for the two logins |
| `NATS_CA` | CA file, if the brokers' certificate isn't publicly trusted |
| `REGION` | This replica's region |
| `ALLOWED_ORIGINS` | Origins of web pages that may call this from another origin |
| `ALLOW_BEARER_TOKENS` | `true` accepts tokens that aren't bound to a key. Default `false` |
| `BUCKET`, `BUCKET_REPLICAS` | The KV bucket, created if missing. Default `edge-boxes`, 3 |
| `LISTEN` | Default `:8080`. Plain HTTP, so put TLS in front of it |

`/healthz` says the process is running. `/readyz` says it knows at least one broker.

## Test

```bash
go test -race ./...
```

This runs three NATS brokers and two tenants' boxes inside the test. Nothing else needs to
be running.

## License

[Apache-2.0](LICENSE)
