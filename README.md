# ceph-connector

Read-only Ceph bridge to Uptriva, webhooks and Prometheus — cluster health, OSD, pool and monitor state from one static binary, outbound-only, nothing installed on any Ceph node.

## What it does

The connector polls the ceph-mgr REST API (the dashboard module, enabled by default on modern Ceph) on any host that can reach it and turns inventory into three things:

- **Inventory** — cluster health with fsid, every OSD with up/in/out state, host and device class, every pool with usage, every monitor with quorum state. In Uptriva each item lands in the Connection Hub, one click away from its own monitor.
- **Metrics** — cluster health gauges, per-OSD state, per-pool usage percent, per-monitor quorum membership.
- **Events** — state transitions detected between polls: an OSD that drops out, a monitor leaving quorum, the cluster slipping from HEALTH_OK to WARN or ERR, objects appearing or vanishing.

## Quick start

```sh
cat > config.yaml <<'YAML'
ceph:
  url: https://ceph-mgr.example.com:8443
  username: "$CEPH_USERNAME"
  password: "$CEPH_PASSWORD"
outputs:
  prometheus:
    enabled: true
    listen: ":9100"
YAML

docker run -d --name ceph-connector \
  -e CEPH_USERNAME -e CEPH_PASSWORD \
  -v "$PWD/config.yaml:/etc/ceph-connector/config.yaml:ro" \
  -p 9100:9100 \
  ghcr.io/uptriva/ceph-connector:latest
```

Or grab a static binary from the releases page and run `ceph-connector -config config.yaml`. No runtime dependencies, CGO-free.

## Ceph credentials

Create a read-only ceph-mgr user — `ceph dashboard ac-user-create` with the `read-only` role covers everything this connector reads: health, OSDs, pools, monitor quorum. Authentication is username/password against `POST /api/auth`; the resulting bearer token is cached and re-authenticated on 401. There is no write path.

Self-signed dashboard certificates can be tolerated with `insecure_skip_verify: true` — the connector logs that loudly at startup.

## Outputs

All three outputs can be active at once.

| Output | Purpose |
|---|---|
| `outputs.uptriva` | Pushes inventory and events to Uptriva's Connection Hub (`/api/v1/uptime/ingest/*`). Create a Ceph connection in the hub, paste its ingest token as `token`. |
| `outputs.webhook` | Posts every batch as one JSON document (`metrics`, `events`, `inventory`) to any HTTPS endpoint, with configurable headers. |
| `outputs.prometheus` | Serves `/metrics` and `/healthz` on the configured listen address — scrape it like any exporter. |

Metrics are emitted to the webhook and Prometheus outputs. Uptriva derives monitor state from inventory and events directly.

## Self-update

The connector watches its own GitHub releases and updates itself in place: it downloads the binary for its platform, verifies it against the release `checksums.txt`, swaps it atomically next to the running binary (keeping a `.bak` rollback copy) and restarts. If the new binary fails to start twice in a row the previous one is restored automatically.

Binary installs self-update directly on disk — use the systemd unit in [deploy/](deploy/), which runs the binary from a connector-writable `/opt/ceph-connector/` and restarts on clean exits so the post-update process comes up. Docker deployments restart the same way through `restart: unless-stopped`; the image itself is only refreshed on re-pull, so pin tags deliberately. Set `update.enabled: false` to pin a version.

## Collected metrics

| Metric | Labels | Meaning |
|---|---|---|
| `ceph_cluster_health_ok` | — | 1 when cluster health is HEALTH_OK |
| `ceph_cluster_health_warn` | — | 1 when cluster health is HEALTH_WARN |
| `ceph_osd_up` | osd, host, class | 1 when the OSD is up and in |
| `ceph_pool_percent_used` | pool | Pool usage as a percentage |
| `ceph_mon_in_quorum` | mon | 1 when the monitor is in quorum |

## Security posture

- **Read-only** — the connector only ever issues GET requests against the ceph-mgr API beyond the auth login itself.
- **Outbound-only** — no listener except the optional Prometheus endpoint, which you can disable.
- **Credential hygiene** — `username`/`password` support `$ENV_VAR` expansion so secrets stay out of the file; the Uptriva output refuses plaintext-HTTP endpoints outside localhost rather than leak the bearer token.
- Runs as an unprivileged user in the container image; no host mounts required.

## Configuration

See [config.example.yaml](config.example.yaml) for every knob. Intervals are per collector, so inventory can walk every five minutes while state metrics poll every minute.

## License

MIT — see [LICENSE](LICENSE).
