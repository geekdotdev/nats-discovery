# nats-discovery

Answers "where can I connect?" for browsers and edge boxes: which NATS brokers are up,
and, for a logged-in user, where their own tenant's boxes are.

It can also keep those names' DNS records in Route 53; see [DNS records](#dns-records).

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
- An entry has no `url` until its name resolves. That applies only when this service keeps
  the DNS records. Browsers should skip such an entry; an edge box can use a broker's `ip`.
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

## DNS records

Off by default. Set `ROUTE53_BROKER_ZONE_ID`, `ROUTE53_BOX_ZONE_ID` or both, which can be
the same zone. Without them, something else must create the records.

- A record is added within seconds, and its name is given out once all of Route 53's
  servers have it, which usually takes under a minute.
- A record is removed after 10 minutes without its broker, or 10 minutes after its box
  moved to another address. If a site stops reporting altogether, its last record stays for
  7 days after the box is dropped from the list. Restarting this service starts these
  waits again.
- If there are no brokers at all, no broker records are removed.
- Only records in exactly this service's own form are touched: a simple A record with a TTL
  of 300 whose name and value are the same address.
- Every replica does this work, and there is no leader.
- **Don't give two deployments the same domain.** Each would remove the other's records.

AWS credentials come from the usual places, including EKS Pod Identity. The role needs:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "route53:ListResourceRecordSets",
      "Resource": "arn:aws:route53:::hostedzone/<zone ID>"
    },
    {
      "Effect": "Allow",
      "Action": "route53:ChangeResourceRecordSets",
      "Resource": "arn:aws:route53:::hostedzone/<zone ID>",
      "Condition": {
        "ForAllValues:StringEquals": { "route53:ChangeResourceRecordSetsRecordTypes": ["A"] },
        "ForAllValues:StringLike": {
          "route53:ChangeResourceRecordSetsNormalizedRecordNames": ["*.nats.example.com", "*.edge.example.com"]
        }
      }
    },
    { "Effect": "Allow", "Action": "route53:GetChange", "Resource": "arn:aws:route53:::change/*" }
  ]
}
```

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
| `ROUTE53_BROKER_ZONE_ID`, `ROUTE53_BOX_ZONE_ID` | Hosted zones to keep records in. Empty means off |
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

One DNS test needs a Route 53 stand-in and is skipped without it:

```bash
uvx --from 'moto[server,route53]' moto_server -p 5055
```

```bash
ROUTE53_TEST_ENDPOINT=http://127.0.0.1:5055 go test ./internal/dns
```

## License

[Apache-2.0](LICENSE)
