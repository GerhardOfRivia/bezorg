# bezorg

`bezorg` is a single-binary Go client for unattended FTP, FTPS, and SFTP downloads. It is built for drops that contain tens of thousands of small files mixed with a smaller number of very large files: every transfer is streamed, partial files resume, and a background daemon keeps the job running after you log out.

The layout matches that split:

- `bezorg` is the client. `bezorg run` downloads in the foreground. `bezorg fetch` hands the job to the daemon and returns immediately.
- `bezorgd` is the daemon. It listens on a private Unix socket, persists job state, and resumes interrupted downloads when it starts. `--web-listen` serves a small dashboard and `--metrics-listen` serves Prometheus metrics from the same binary.

## Install

Release archives cover Linux on AMD64 and ARM64. The installer verifies `checksums.txt` from the GitHub release, then places `bezorg` and `bezorgd` in `~/.local/bin` (`BEZORG_INSTALL_DIR` overrides that). `BEZORG_VERSION` pins a tag.

```sh
curl -fsSL https://raw.githubusercontent.com/GerhardOfRivia/bezorg/refs/heads/main/install.sh | sh
```

## Build

The module requires Go 1.27. The build is pure Go and produces static binaries.

```sh
make build
# bin/bezorg and bin/bezorgd
./bin/bezorg version
./bin/bezorgd version
```

Install both onto the host that should receive the delivery:

```sh
sudo install -m 0755 bin/bezorg bin/bezorgd /usr/local/bin/
```

`make test` runs the unit tests, including an in-process FTP server (resume, REST, NOOP, checksums) and an in-process SFTP server.

## Foreground: a small test delivery

`examples/small.yaml` is a lab-sized FTP drop. `${BEZORG_PASSWORD}` is read from the environment when the file is loaded.

```sh
export BEZORG_PASSWORD='secret'
bezorg run --config examples/small.yaml
```

The same settings can be passed as flags:

```sh
bezorg run \
  --protocol ftp \
  --host ftp.example.com --port 21 \
  --user delivery --password "$BEZORG_PASSWORD" \
  --remote /incoming/sample \
  --local /data/sample \
  --concurrency 2 \
  --checksum auto
```

`--dry-run` lists the remote tree and does not write. A run is safe to repeat: files whose local size already matches are skipped, and a `*.bezorg-partial` file is resumed instead of fetched from byte zero.

Cron can call `bezorg run` directly. The process stays in the foreground and its exit code is the result of the delivery.

## Background: a multi-thousand-file imagery drop

`examples/imagery.yaml` is the shape of a real drop: explicit FTPS, six connections, at most two of them used for large rasters, keepalive on the control connection, and several job-level retries if the server disappears for a few minutes.

Start the daemon (or the systemd unit below), then queue the job:

```sh
sudo systemctl enable --now bezorgd
export BEZORG_PASSWORD='secret'
bezorg fetch --config /etc/bezorg/imagery.yaml
# prints a job id, for example 4f2a91c0b7e3

bezorg status 4f2a91c0b7e3
bezorg logs --follow 4f2a91c0b7e3
bezorg wait 4f2a91c0b7e3
```

`fetch` returns as soon as the daemon has queued the job. The download continues if the shell exits. `wait` is the cron-friendly form: it blocks and exits with the job's status. `cancel` stops a job. `retry` queues a failed, canceled, or interrupted job again; files that already match are not downloaded a second time.

SFTP uses the same commands. Set `protocol: sftp`, port 22, and either a password or a key:

```yaml
protocol: sftp
host: sftp.example.com
port: 22
user: imagery
private_key: ~/.ssh/id_ed25519
known_hosts: ~/.ssh/known_hosts
remote: /outgoing/2026-11-17
local: /data/imagery/2026-11-17
```

`protocol: auto` reads the service banner once per job and reuses that result for later dials. An `SSH-` banner selects SFTP and a `220` banner selects plain FTP. Explicit and implicit FTPS are not guessed; set `ftps` or `ftps-implicit`.

## What the daemon stores

Job records live under the state directory (`BEZORG_STATE_DIR`, or `~/.local/state/bezorg`). Each job is a directory:

- `job.json` holds the settings, including the password, mode `0600`
- `log` is the job log

The control socket (`BEZORG_SOCKET`, or `$XDG_RUNTIME_DIR/bezorg/bezorg.sock`) is mode `0600`. API responses redact the password. On startup the daemon re-queues jobs that were `queued`, `running`, or `interrupted`.

## How a transfer works

Listing uses MLSD when the server advertises it, with LIST as a fallback. FTP is always binary. Each worker keeps its own connection and reuses it across files.

- **Resume.** FTP sends `REST` plus `RETR`. SFTP seeks to the local partial length. The partial name is the destination plus `.bezorg-partial`.
- **Atomic completion.** The partial file is synced, the size is checked, and an optional checksum is checked. Only then is it renamed onto the final path.
- **Mixed files.** Files at or above `large_min_bytes` (default 64 MiB), files of at least 8 MiB, use a separate lane. `large_concurrency` caps that lane (default 2 when concurrency is higher). The other workers stay on the small-file lane, so one multi-gigabyte raster cannot occupy every connection.
- **Order.** `order: listed` (the default) keeps the remote walk order and that mixed-lane split. `newest`, `oldest`, `largest`, and `smallest` sort the listing and start files in that order. The large-file cap still applies: a large file waits when that cap is full, and a later eligible file can start. Several connections run at once, so files can finish out of order. Ties break on the relative path. A missing size or modification time sorts last. If a time order is requested and the listing has no times, the job logs a warning and orders by path.
- **Keepalive.** During a long FTP transfer the control connection sends `NOOP`. SSH sends `keepalive@openssh.com`. TCP keepalive is enabled on both. A server that rejects a mid-transfer `NOOP` is disconnected and the next file dials again; the bytes already on disk are kept.
- **Retries.** Timeouts, resets, short reads, `421`, `425`, `426`, and `530` retry with exponential backoff and a new connection. `421` and `530` also pull one connection slot out of circulation for 30 seconds. Shared FTP accounts often answer a session cap with `530`, including a generic login failure, so that reply is retried. Missing files do not retry. `job_retries` runs the whole job again after a transient failure; completed files are skipped.
- **Checksums.** FTP uses `HASH` (then `XSHA256`, `XSHA1`, `XMD5`, or `MD5`) on the same worker connection that downloaded the file. Otherwise a sidecar named `<file>.sha256`, `<file>.sha1`, or `<file>.md5` is read. `checksum: require` fails a file when neither is available. SFTP has no standard hash command, so only sidecars are used. Checksums are streamed from disk after the download, not held in memory.
- **Passive FTP.** Data connections are passive. EPSV is tried first and then PASV. The PASV address is replaced with the control host unless `trust_pasv_ip` is set. `--disable-epsv` and `--force-ipv4` cover the usual broken servers.
- **Bandwidth.** `--bandwidth 20M` (or `bandwidth:` as a byte count in YAML) is a global token bucket shared by every worker in the job.

A remote directory is mirrored into the local directory. A remote file is saved inside the local directory when that path is an existing directory or ends in `/`; otherwise the local path is the output file. Symlinks are skipped and logged. Directory structure is created as files arrive.

## Configuration

YAML keys match the flags (`large-concurrency` on the command line, `large_concurrency` in the file). Flags win. Durations are strings such as `30s` and `2m`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `protocol` | `auto` | `auto`, `ftp`, `ftps`, `ftps-implicit`, `sftp` |
| `concurrency` | `6` | Connections per job. Hard cap 64. |
| `large_concurrency` | `2` | Large-file streams. `0` picks the default. |
| `large_min_bytes` | 64 MiB | Size that enters the large lane. |
| `order` | `listed` | Download start order: `listed`, `newest`, `oldest`, `largest`, or `smallest`. |
| `connect_timeout` | `30s` | Dial and login. |
| `stall_timeout` | `2m` | No bytes received. The transfer is aborted and resumed. |
| `keepalive` | `45s` | Control-connection keepalive. `0s` disables it. |
| `keepalive_min_bytes` | 32 MiB | Smallest file that sends FTP `NOOP` during the transfer. |
| `command_timeout` | `2m` | LIST, SIZE, and similar commands. |
| `retries` | `8` | Attempts per file, including the first. |
| `job_retries` | `3` | Extra passes over the job after a transient failure. |
| `checksum` | `auto` | `off`, `auto`, or `require`. |
| `bandwidth` | unlimited | Bytes per second for the whole job. |
| `probe_zero_size` | `true` | Confirm a listed size of 0 with `SIZE`. |
| `temp_suffix` | `.bezorg-partial` | Suffix for the file being written. |
| `external_id` | empty | Optional correlation id, at most 256 bytes. Copied into the completion manifest. |
| `done_suffix` | `.bezorg-done.json` | Suffix appended to `local` for the completion manifest. `--done-suffix` overrides the job. An empty job value uses `BEZORG_DONE_SUFFIX`. |

`insecure: true` skips TLS verification and SSH host-key checking. Leave it off and use `known_hosts` for SFTP.

## Completion manifest

A successful job, including a foreground `bezorg run`, writes one manifest after every file has been renamed onto its final name. The manifest is the last thing bezorg writes for that job. Its appearance means the whole delivery is complete. A failed or interrupted job does not publish one. A crash while the manifest is still a temp file leaves no manifest behind; the partial data files stay so the next run can resume, and the manifest is written only when that run finishes.

The file name is the job's `local` path plus `done_suffix`. The default suffix is `.bezorg-done.json`.

| `local` | Manifest path |
| --- | --- |
| `/data/incoming/tile.tif` (one file) | `/data/incoming/tile.tif.bezorg-done.json` |
| `/data/incoming` (a directory) | `/data/incoming.bezorg-done.json` |

`done_suffix` can be set per job (`done_suffix:`), with `--done-suffix`, or with `BEZORG_DONE_SUFFIX` when the job leaves it empty. The flag wins. Use a suffix such as `_SUCCESS` or `.eot` to match an existing convention. It must be a filename suffix of at most 64 bytes and must differ from `temp_suffix`.

The manifest is JSON, schema `schema/bezorg-done.schema.json`, Go type `transfer.Manifest`. `version` is 1. `job_id` is empty for `bezorg run`. `external_id` is present and empty when the job did not set one. `remote` is the remote path, or a URL with any userinfo removed, so it never contains credentials. `completed_at` is RFC3339 UTC. `files` lists every delivered object. `path` is relative to the directory that contains the manifest and uses forward slashes. `sha256` is the lowercase hex digest of that named file.

A single-file delivery of `alpha` (5 bytes) looks like this:

```json
{
  "version": 1,
  "job_id": "4f2a91c0b7e3",
  "external_id": "batch-42",
  "remote": "/incoming/tile.tif",
  "completed_at": "2026-11-23T08:29:00Z",
  "files": [
    {
      "path": "tile.tif",
      "size": 5,
      "sha256": "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
    }
  ]
}
```

A directory job uses the same document. With `local: /data/incoming`, the manifest is `/data/incoming.bezorg-done.json` and each `path` starts with `incoming/`.

`external_id` is optional on the job. Set it in YAML (`external_id:`), with `--external-id` on `bezorg run` and `bezorg fetch`, or through the HTTP API. The daemon stores it on the job record (not inside the saved connection settings) and indexes it for an exact match. The same id may label more than one job. `bezorg jobs --external-id batch-42` and `GET /api/v1/jobs?external_id=batch-42` return those jobs. `bezorg status` prints the id when one is set. An empty id is omitted from the job JSON and is `""` in the manifest.

Point an onderzeeer watch at the directory that will contain the manifest. Ignore `*.bezorg-partial` so a pipeline starts only when the manifest appears, not while a file is still being written. Read `external_id` from the manifest itself:

```yaml
exclude:
  - "*.bezorg-partial"
```

```go
daemon.SetFileExternalID(func(_ config.WatchConfig, file watcher.File) (string, error) {
    body, err := os.ReadFile(file.Path)
    if err != nil {
        return "", err
    }
    var manifest struct {
        ExternalID string `json:"external_id"`
    }
    if err := json.Unmarshal(body, &manifest); err != nil {
        return "", err
    }
    return manifest.ExternalID, nil
})
```

## Download events

`bezorgd` appends a durable event for each download transition. The log lives in the state directory under `events/`, mode `0600`. Sequence numbers start at 1, survive a restart, and are not reused when old lines are deleted. The newest 10,000 events are kept.

| Type | When |
| --- | --- |
| `download.queued` | The job is accepted, or a crashed running job is queued again on startup |
| `download.started` | A worker begins the transfer |
| `download.succeeded` | The completion manifest has been renamed into place |
| `download.failed` | The job stopped with a failure and will not retry on its own |
| `download.retried` | A transient failure, or `bezorg retry`, queued the job again |
| `download.interrupted` | The daemon stopped while the job was running |

The payload carries `seq`, `job_id`, `external_id` when set, `remote`, `local`, `status`, `attempts`, `bytes`, and the event and job timestamps. `download.succeeded` also carries `manifest`, the absolute path of the completion marker.

```text
GET /api/v1/events?after=0&timeout=25&stream=poll
GET /api/v1/events?after=0&timeout=60&stream=sse
```

`stream=poll` is JSON: `{events, after, next}`. Pass `next` back as `after`. `stream=sse` is `text/event-stream` with `id`, `event`, and `data`. `Last-Event-ID` overrides `after`. An empty `Accept`, or `*/*`, stays on JSON so plain curl does not have to set a header. `Accept: text/event-stream` selects SSE when `stream` is omitted. `timeout` is seconds from 0 to 60 and defaults to 25. `0` returns what is already stored. A cursor older than the retained window resumes at the next stored sequence. Reads follow the same token rules as the other GET routes. The Unix socket does not serve this stream.

## Webhooks

A webhook is a subscription on this daemon. Create and delete require the bearer token. List does not, when public read is on. The secret is stored mode `0600` next to the job records and is never returned or logged.

```text
POST   /api/v1/webhooks
GET    /api/v1/webhooks
DELETE /api/v1/webhooks/{id}
GET    /api/v1/webhooks/{id}/deliveries?status=pending
```

The POST body is `url`, `secret` (16 to 256 bytes), optional `events` (empty matches every download event), and optional `max_attempts` (default 8, maximum 20). The response omits the secret.

Each later event queues a delivery. The POST body is the event JSON. Headers are `X-bezorg-Event`, `X-bezorg-Delivery`, and `X-bezorg-Signature: t=<unix>,v1=<hex>`. The signed string is the decimal unix time, a period, and the exact body bytes. The MAC is HMAC-SHA256, lowercase hex. Redirects are not followed. A 2xx response succeeds. Anything else retries with exponential backoff from 2 seconds, capped at 5 minutes. The delivery id stays the same across tries. After `max_attempts` the delivery is `dead` and can be listed with `status=dead`. A crash while a try is leased does not consume an attempt; the lease lasts 30 seconds. Deleting a webhook deletes its delivery history.

`bezorg_webhook_deliveries_total` counts tries as `succeeded`, `retry`, or `dead`.

## Creating a download

`POST /api/v1/jobs` queues a download on the daemon. The bearer token is required. The body uses the same connection fields as a job file (`protocol`, `host`, `user`, `password`, `remote`, `local`, and the rest), plus:

| Field | Meaning |
| --- | --- |
| `source` | Remote path, or an `ftp`, `ftps`, or `sftp` URL. A URL must not contain a password. |
| `destination` | Absolute local file or directory. Same role as `local`. |
| `external_id` | Optional correlation id. A non-empty id is unique. |
| `priority` | Integer from -1000000 to 1000000. Higher values run first. Default 0. |
| `metadata` | JSON object, at most 8192 bytes. It is stored and returned, and it is not logged. |

`destination` is cleaned. Symlinks in the existing prefix are resolved and the rest of the path stays under that directory. The filesystem root and the daemon state directory are rejected, so a download cannot overwrite job records or webhook secrets.

A new download returns **201** `{"job": ...}`. The password is redacted. Repeating the POST with the same non-empty `external_id` returns **409** and the existing job:

```json
{"error": {"code": "external_id_conflict", "message": "A download with this external_id already exists"}, "job": {}}
```

Treat that as the idempotent result and continue with the returned job. An empty `external_id` always creates a new download. `bezorg fetch --external-id` uses the same rule and prints the existing id.

The request and response shapes are in the OpenAPI document at `/openapi.json`. `/docs/` is a short pointer to that document and to the handoff below. Neither URL requires the token.

## bezorg and onderzeeer

Bezorg finishes each file by renaming `name.bezorg-partial` onto `name` only after the bytes are synced and checked. After every file in the job has that final name, it writes one completion manifest and renames that into place last. Onderzeeer should watch the directory that contains the manifest and start the pipeline on the manifest, not on the data files. Ignore `*.bezorg-partial` so an in-progress download or an in-progress manifest does not start a job.

A single-file `destination` of `/data/incoming/tile.tif` puts the manifest at `/data/incoming/tile.tif.bezorg-done.json`, so the watch is `/data/incoming`. A directory `local` of `/data/incoming` puts the manifest beside that directory, at `/data/incoming.bezorg-done.json`, so the watch is `/data`.

```yaml
# bezorg
external_id: batch-42
local: /data/incoming/tile.tif
temp_suffix: .bezorg-partial
done_suffix: .bezorg-done.json
```

```yaml
# onderzeeer
watches:
  - name: incoming
    path: /data/incoming
    settle_for: 1s
    exclude:
      - "*.bezorg-partial"
    pipeline:
      - name: process
        program: /opt/workflows/process
        args: ["{{file}}"]
```

```go
daemon.SetFileExternalID(func(_ config.WatchConfig, file watcher.File) (string, error) {
    body, err := os.ReadFile(file.Path)
    if err != nil {
        return "", err
    }
    var manifest struct {
        ExternalID string `json:"external_id"`
    }
    if err := json.Unmarshal(body, &manifest); err != nil {
        return "", err
    }
    return manifest.ExternalID, nil
})
```

One job produces one manifest, so one onderzeeer job can carry that `external_id`. The same id is on the bezorg job, the manifest, `GET /api/v1/jobs?external_id=batch-42`, every event, and the webhook body. `download.succeeded` includes `manifest`, the absolute path of the marker.

Agents should follow events instead of polling. Replace the token path with the one from the daemon log.

```bash
TOKEN=$(cat /run/bezorg/bezorg.sock.web-token)

# Queue one file. A second POST with this external_id returns 409 and the same job.
curl -sS -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"external_id":"batch-42","source":"ftp://delivery@ftp.example/incoming/tile.tif","destination":"/data/incoming/tile.tif","password":"'"$BEZORG_PASSWORD"'","priority":1,"metadata":{"sensor":"landsat"}}' \
  http://127.0.0.1:8080/api/v1/jobs

# JSON long-poll. curl's default Accept selects this mode.
curl -sS -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/api/v1/events?after=0&timeout=25&stream=poll"

# Server-Sent Events. Resume with the last id, or send Last-Event-ID.
curl -N -H "Authorization: Bearer $TOKEN" -H "Accept: text/event-stream" \
  "http://127.0.0.1:8080/api/v1/events?after=0&timeout=60"

# Webhook for terminal outcomes. The secret is not returned.
curl -sS -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://agent.example/hooks/bezorg","secret":"replace-with-a-random-secret","events":["download.succeeded","download.failed"],"max_attempts":8}' \
  http://127.0.0.1:8080/api/v1/webhooks
```

Pass `next` from a JSON page back as `after`. A stream that falls behind the retained 10,000 events resumes at the next stored sequence. `download.succeeded` is written only after the completion manifest has been renamed into place, and its payload includes that path.

Webhook signatures use the raw body. The signed string is the decimal unix time, a period, and those exact bytes. Reject a timestamp outside the window you accept, then compare the hex in constant time:

```python
import hashlib, hmac, time

def verify(secret: bytes, body: bytes, header: str, tolerance: int = 300) -> bool:
    parts = dict(item.split("=", 1) for item in header.split(","))
    stamp = int(parts["t"])
    if abs(int(time.time()) - stamp) > tolerance:
        return False
    digest = hmac.new(secret, f"{stamp}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(digest, parts["v1"])
```

`X-bezorg-Delivery` stays the same when a delivery is retried, so receivers can ignore a duplicate. Redirects are not followed. `X-bezorg-Event` is the event type, for example `download.succeeded`.


## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | The delivery finished. A dry run also exits 0. |
| 1 | One or more files failed, or the daemon hit an error. |
| 2 | The command line or the config is invalid. |
| 3 | `bezorgd` is not running, or another daemon already owns the socket. |
| 4 | The job was canceled or the process received SIGINT/SIGTERM. |

A canceled or interrupted download leaves partial files in place. The next run resumes them.

## systemd

`contrib/systemd/bezorgd.service` runs the daemon as user `bezorg`, with state in `/var/lib/bezorg` and the socket at `/run/bezorg/bezorg.sock`.

```sh
sudo useradd --system --home-dir /var/lib/bezorg --create-home --shell /usr/sbin/nologin bezorg
sudo install -m 0755 bin/bezorg bin/bezorgd /usr/local/bin/
sudo install -m 0644 contrib/systemd/bezorgd.service /etc/systemd/system/bezorgd.service
sudo systemctl daemon-reload
sudo systemctl enable --now bezorgd
```

Clients on the same host then use:

```sh
export BEZORG_SOCKET=/run/bezorg/bezorg.sock
```

The socket is reachable by the `bezorg` user. Grant the account that submits jobs access to that runtime directory, or run `bezorg fetch` as `bezorg`.

`Restart=on-failure` brings the daemon back after a crash. Jobs that were in flight are marked interrupted on a clean stop and are queued again on the next start.

### Per-user service

`contrib/systemd/user/bezorgd.service` runs the daemon in your systemd user manager. A user unit cannot set `User=` or `Group=`, and this one does not use `/var/lib/bezorg` or `/run/bezorg`. `%S` is the user state home (`~/.local/state`, or `$XDG_STATE_HOME`) and `%t` is `$XDG_RUNTIME_DIR`, so state is `%S/bezorg` and the socket is `%t/bezorg/bezorg.sock`. A `bezorg` command in the same session finds that socket on its own.

Install the binaries as above, then:

```sh
mkdir -p ~/.config/systemd/user
cp contrib/systemd/user/bezorgd.service ~/.config/systemd/user/bezorgd.service
systemctl --user daemon-reload
systemctl --user enable --now bezorgd
loginctl enable-linger "$USER"
```

Lingering keeps the user manager running after logout, so a delivery continues. Without it the service stops with the last session, and interrupted jobs are queued again at the next login. The user manager has no `network-online.target`; the daemon retries if it starts before the network is up. `local` in the job config has to be a directory this user can write.

## Web dashboard

The dashboard is compiled into `bezorgd` and stays off until a listen address is set. Loopback is the usual choice. A wildcard (`0.0.0.0:8080` or `[::]:8080`) is allowed and logged as a warning, because the traffic is plain HTTP. Any other address is refused. Connect to a wildcard listener by literal IP; arbitrary hostnames are rejected.

```sh
bezorgd --web-listen 127.0.0.1:8080
```

`BEZORG_WEB_LISTEN` is the same setting. On startup the daemon writes a bearer token beside the control socket, named `<socket>.web-token`, mode `0600`. The path is in the log line `web dashboard listening`. The file is replaced at startup and removed on a clean shutdown. For the system service:

```sh
sudo cat /run/bezorg/bezorg.sock.web-token
```

Open the listen address and paste that token. The page lists jobs, progress, in-flight files, failures, and the job log, and it can cancel or retry. Those actions are the same ones as `bezorg cancel` and `bezorg retry`. Passwords and key passphrases are redacted before they reach the browser. New deliveries are still submitted with `bezorg fetch`, so the server password is not typed into the page.

`BEZORG_WEB_PUBLIC_READ=true` lets anyone who can reach the listener browse without a token. Cancel and retry still require one. The variable accepts `true` or `false` (also `1` or `0`). An invalid value stops `bezorgd` from starting. When it is unset, every API read needs the token. The HTML, CSS, and script are always served so the page can show the unlock form.

The socket directory has to be private (`0700`), which is how `bezorgd` creates it. The token authorizes actions as the daemon user. Prefer loopback and an SSH tunnel. A wildcard bind exposes every interface.

The page talks to:

| Method | Path | Auth |
| --- | --- | --- |
| GET | `/api/v1/system` | token, unless public read |
| GET | `/api/v1/jobs` | token, unless public read. `?external_id=` matches that id exactly |
| GET | `/api/v1/events?after=N` | token, unless public read. JSON long-poll, or SSE when `stream=sse` or `Accept: text/event-stream` |
| GET | `/api/v1/jobs/{id}` | token, unless public read |
| GET | `/api/v1/jobs/{id}/logs?after=N` | token, unless public read |
| POST | `/api/v1/jobs` | token. Creates a download. A repeated `external_id` returns 409 and the existing job |
| POST | `/api/v1/jobs/{id}/cancel` | token |
| POST | `/api/v1/jobs/{id}/retry` | token |

Send `Authorization: Bearer <token>`. Unknown API paths return JSON. The Unix-socket API under `/v1/` is unchanged and does not use this token.

## Metrics

`bezorgd` and `bezorg run` can expose a Prometheus text endpoint. It stays off unless a listen address is set, same as the dashboard. The address is a process setting, not a field in the job YAML: the daemon covers every job it runs, and a foreground `bezorg run` covers that one delivery.

```sh
bezorgd --metrics-listen 127.0.0.1:9090
```

`BEZORG_METRICS_LISTEN` is the same setting. `--metrics-listen` overrides it. An empty value or `off` disables the endpoint, which is the default. `disabled`, `none`, and `-` also disable it. Loopback and `localhost` are accepted. A wildcard (`0.0.0.0:9090` or `[::]:9090`) is accepted and logged as a warning, because scrapes are unauthenticated. Any other address is refused.

```sh
bezorg run --config examples/imagery.yaml --metrics-listen 127.0.0.1:9090
```

Scrape `GET /metrics`:

```yaml
scrape_configs:
  - job_name: bezorg
    static_configs:
      - targets: ["127.0.0.1:9090"]
```

Inside a container, bind a wildcard and publish it on the host loopback:

```sh
docker run -d --name bezorgd --restart on-failure \
  -p 127.0.0.1:9090:9090 \
  -e BEZORG_STATE_DIR=/var/lib/bezorg \
  -e BEZORG_SOCKET=/run/bezorg/bezorg.sock \
  -v bezorg-state:/var/lib/bezorg \
  bezorg bezorgd --metrics-listen 0.0.0.0:9090
```

Bezorg only downloads, so the series have no direction label. Labels stay small: protocol (`ftp`, `ftps`, `ftps-implicit`, `sftp`, or `auto`), plus outcome, lane, and a few fixed error classes. Paths, hosts, and job ids are not labels. An unexpected label value is reported as `other`, or `unknown` for the protocol. With `protocol: auto`, dials that fail before the banner is recognized stay `auto`; later series use `ftp` or `sftp`.

Histograms use buckets from 50ms through 2h and also export `_bucket`, `_sum`, and `_count`.

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `bezorg_transfers_total` | counter | `protocol`, `outcome` | Files finished by a worker. `outcome` is `downloaded`, `skipped` (the local file already matched), or `failed`. |
| `bezorg_transfer_resumes_total` | counter | `protocol` | Downloaded files that continued from a partial file. |
| `bezorg_transfer_bytes_total` | counter | `protocol` | Bytes read from the server. Bytes already on disk and skipped files are not included. A retry that reads the same bytes again counts them again. |
| `bezorg_transfer_duration_seconds` | histogram | `protocol`, `outcome` | Time to finish one file, including that file's retries. |
| `bezorg_transfers_active` | gauge | `protocol`, `lane` | Files in progress, including retry backoff. `lane` is `small` or `large`. |
| `bezorg_connections_total` | counter | `protocol`, `result` | Dial attempts for listings and worker sessions. `result` is `success` or `error`. The optional checksum helper is not included. |
| `bezorg_connections_active` | gauge | `protocol` | Worker sessions currently open. A listing connection is closed before this gauge moves. |
| `bezorg_connection_penalties_total` | counter | `protocol` | Times a connection slot was held back for 30 seconds after the server reported a session limit. |
| `bezorg_errors_total` | counter | `protocol`, `scope`, `kind` | Classified failures. `scope` is `dial`, `list`, `file`, or `job`. `kind` is `fatal`, `transient`, `limit`, or `restart`. Retried failures are included. Cancellation is not. |
| `bezorg_retries_total` | counter | `protocol`, `scope`, `kind` | Retries scheduled after one of those failures. |
| `bezorg_listing_duration_seconds` | histogram | `protocol`, `result` | Time to list the remote tree. `result` is `success` or `error`. `_count` is the number of listings. |
| `bezorg_queue_files` | gauge | `lane` | Files waiting for a worker, across jobs. In-flight files are `bezorg_transfers_active`. |
| `bezorg_jobs_queued` | gauge | | Daemon jobs waiting for a free slot. |
| `bezorg_jobs_active` | gauge | | Daemon jobs running. |
| `bezorg_jobs_limit` | gauge | | `--max-jobs`. Zero in a foreground `bezorg run`, which does not queue jobs. |
| `bezorg_jobs_total` | counter | `protocol`, `outcome` | Job attempts. `outcome` is `completed`, `failed`, `canceled`, `interrupted`, or `retried`. |
| `bezorg_job_duration_seconds` | histogram | `protocol`, `outcome` | Wall time of one job attempt. A retry includes the backoff before the job is queued again. |
| `bezorg_build_info` | gauge | `version` | Always 1. The `version` label is the binary version. |
| `bezorg_webhook_deliveries_total` | counter | `result` | Webhook HTTP tries. `result` is `succeeded`, `retry`, or `dead`. URLs are not labels. |

The same registry includes the standard Go collectors (`go_goroutines`, `go_threads`, `go_info`, `go_gc_duration_seconds`, `go_memstats_*`, and the default `runtime/metrics` series) and process collectors (`process_cpu_seconds_total`, `process_resident_memory_bytes`, `process_virtual_memory_bytes`, `process_virtual_memory_max_bytes`, `process_open_fds`, `process_max_fds`, `process_start_time_seconds`). Those names are not prefixed with `bezorg_`.

Job gauges stay at zero for `bezorg run`. File, connection, listing, and queue series move in both processes.

## Container

`make build` produces static binaries, so the same `bezorg` and `bezorgd` run as the container's main process. `contrib/container/Dockerfile` copies them into a small image that has a CA bundle. FTPS verification uses that store. Plain FTP and SFTP do not.

```sh
make build
docker build -f contrib/container/Dockerfile -t bezorg .
```

Podman accepts the same flags. The container only dials out (control connection and passive data connections), so it publishes no ports. Leave `trust_pasv_ip` unset: the client replaces the PASV address with the control host, which is the address reachable from the container.

A foreground delivery is one process. Mount the config read-only and mount `local` at the path named in the file. `${BEZORG_PASSWORD}` is read from the environment when the config is loaded.

```sh
docker run --rm \
  -e BEZORG_PASSWORD \
  -v "$PWD/examples/small.yaml:/config/small.yaml:ro" \
  -v /data/sample:/data/sample \
  bezorg \
  bezorg run --config /config/small.yaml
```

The image's default command is `bezorgd`. Give it a state volume and a download volume. Job records, including the password in `job.json`, live in the state directory; a container restart resumes interrupted jobs only when that directory survives. `--restart on-failure` replaces the systemd unit. The process handles SIGTERM and can be PID 1.

```sh
docker run -d --name bezorgd --restart on-failure \
  -e BEZORG_STATE_DIR=/var/lib/bezorg \
  -e BEZORG_SOCKET=/run/bezorg/bezorg.sock \
  -v bezorg-state:/var/lib/bezorg \
  -v /data/imagery:/data/imagery \
  -v "$PWD/examples/imagery.yaml:/config/imagery.yaml:ro" \
  bezorg
```

The dashboard is off unless the process is started with `--web-listen`. Prometheus metrics are off unless `--metrics-listen` is set; see [Metrics](#metrics). Inside the container that address has to be a wildcard, and the published port should stay on the host loopback:

```sh
docker run -d --name bezorgd --restart on-failure \
  -p 127.0.0.1:8080:8080 \
  -e BEZORG_STATE_DIR=/var/lib/bezorg \
  -e BEZORG_SOCKET=/run/bezorg/bezorg.sock \
  -v bezorg-state:/var/lib/bezorg \
  -v /data/imagery:/data/imagery \
  bezorg bezorgd --web-listen 0.0.0.0:8080
```

The token is in the container log (`token_file`) and in that file inside the container. HTTP on the published port is unencrypted.

`fetch`, `status`, `logs`, and `wait` talk to the daemon over the Unix socket. Run them in the same container so they see that socket and the same uid (the socket is mode `0600`):

```sh
docker exec -e BEZORG_PASSWORD -e BEZORG_SOCKET=/run/bezorg/bezorg.sock bezorgd \
  bezorg fetch --config /config/imagery.yaml
```

A second container can submit jobs when it mounts the socket directory and uses the same uid. Set `BEZORG_SOCKET` in both. The state directory, the socket directory, and `local` must be writable by that uid.

SFTP needs the key and `known_hosts` mounted in, with absolute paths in the config. A path that starts with `~` is expanded from `$HOME`.

## Logging

Text logs are the default. `--log-format json` switches the daemon and foreground runs to JSON. Each file completion, retry, and skip is a log line with the remote path. A progress line is written about every five seconds with files done, bytes done, and the recent rate. `bezorg logs <job>` reads the copy stored next to the job record.

## Operational notes

- Prefer fewer connections over a faster listing. Six connections, two of them large, is a reasonable start for a delivery server that also limits sessions. Raise `concurrency` only after the server accepts it. A `421` or `530` backs off, opens a new connection, and temporarily reduces the number of new dials. The daemon also caps connections to one host across jobs with `--max-host-connections` (default 6).
- Very large rasters are streamed in 256 KiB chunks (smaller when a bandwidth limit is set). They are not loaded into memory.
- If a download stalls, the stall timeout closes the data connection and the next attempt continues from the partial file. The remote file is not trusted until its size matches and, when configured, its checksum matches.
- FTPS session tickets are cached so data connections can resume the TLS session. Servers that require session reuse are the usual reason an explicit FTPS listing succeeds and the first `RETR` fails; the retry dials again with the same cache.
- Do not point `local` at a directory that already contains unrelated files of the same names. A matching size is treated as complete.

![bezorg-icon.jpg](bezorg-icon.jpg)
