# Host Monitor (Go)

A small Linux program written in Go that continuously pings configured hosts and serves a real-time web dashboard showing latency, packet loss and status.

Features:
- Command-line flags: `-hosts`, `-port`, `-interval` (and extras)
- Per-host probes running concurrently
- Metrics: avg/min/max latency, packet loss %, consecutive losses, last seen
- Live web UI with charts and table (Chart.js)
- Live updates via Server-Sent Events (SSE)
- Optional systemd unit file included
- Works without root if you grant `cap_net_raw` to the binary

## Files
- `main.go` — the app
- `static/index.html` — web UI (Chart.js)
- `Makefile`
- `host-monitor.service` — example systemd unit
- `go.mod`

## Command-line flags
- `-hosts` (comma-separated) default: `8.8.8.8,1.1.1.1`
- `-port` (web UI port) default: `8080`
- `-interval` probe interval seconds default: `5`
- `-timeout` probe timeout seconds default: `2`
- `-history` samples to keep per-host default: `120`
- `-privileged` true|false, use raw ICMP (requires root or `cap_net_raw`)
- `-webdir` directory to serve static files (default: `./static`)
- `-update-interval` how often server broadcasts updates (seconds) default: `2`

## Build
```bash
git clone <your-repo-url>
cd host-monitor
make build
