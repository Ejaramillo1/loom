# DSH trajectory capture (v1)

This opt-in Cordis plugin imports logical DSH session-format v4 records into
Loom's retained archive. It does not resume agents, replay tools, transfer
attachment bytes, or record exact provider wire requests.

## Configure Loom

Use the SQLite or PostgreSQL storage backend with migrations enabled. Enable
Loom's JWT authentication and bind the verified JWT subject to the intended
project explicitly, e.g. set `LOOM_TRAJECTORY_PROJECT_BINDINGS` to
`{"your-verified-jwt-subject":["loom"]}`. Start the existing Loom server with
its HTTP gateway enabled on loopback. The service is not registered without
bindings, and refuses to enable without JWT auth. No legacy x-user-id header
can grant trajectory access. Every read/append is owner-private. Set
`LOOM_TRAJECTORY_TOKEN` in the shell to an authorized JWT; never put it in the
profile, source or logs.

REST: POST `/v1/projects/{project}/trajectories:append`; GET
`/v1/projects/{project}/trajectories`, `/{trace_id}` and
`/{trace_id}/events` beneath that collection. The corresponding generated
gRPC service is TrajectoryService. Sequence fields are protojson decimal
strings. HTTP bodies over 64 MiB are rejected with 413; the service's 8 MiB
logical event limit returns ResourceExhausted (gateway 429). No truncation.
The service does not currently implement a quota beyond request-size limits.

## Mount the bridge

Install this local package in the chosen DSH profile's npm environment, using
DSH 0.2.2-rc.5 and the shipped JSONL persistence plugin. Place the following in
the *one* selected profile's plugin list (replace the package path with the
actual local install path):

```yaml
- id: loom-dsh-trajectory
  name: /absolute/path/to/loom/integrations/dsh-trajectory/index.mjs
  config:
    enabled: false
    profile_path: null
    persistence_root: null
    workspace_root: null
    gateway_url: http://127.0.0.1:9090
    project: loom
    token_env: LOOM_TRAJECTORY_TOKEN
    source_instance_id: null
    historical_session_ids: []
    retention: null
```

Before enabling, verify the profile path and the effective JSONL persistence
root; generate a UUID once and retain it; set the canonical workspace and
project explicitly; choose retention `keep_until_manual_deletion`. Enable
only if importing existing sessions under that workspace is intended. Root
matching uses canonical path containment and explicitly recorded subagent
ancestry. The bridge reads detached headers for discovery, processes at most
100 discovered historical sessions per reconciliation, imports current
materialized v4 data only, and can accept explicit historical IDs.

Durable live prefixes are captured before the flush barrier. Acknowledgments
are reconciled and exact records retried after failure. Source data remains
local when the gateway is unavailable. The pinned JSONL backend's runtime
root property is checked against configuration; other persistence providers
are not supported without an equivalent check. Retention has no automated
expiry; deleting archived data is an operator database maintenance action.
Private prompts/tool results can contain credentials; do not enable capture
without authorization for the workspace.

## Read in the IDE

In the separate Loom IDE repository, launch Tauri with
`LOOM_TRAJECTORY_GATEWAY_URL=http://127.0.0.1:9090` and the authorized
`LOOM_TRAJECTORY_TOKEN`. Open **View > Trajectories**. The existing Track B
feed may run on a different adapter URL; credentials remain in Rust.

The PR baseline has no Loom FeedService. The archive does not depend on it;
the IDE recognizes correctly scoped `trajectory.available` feed links if
present, but the bridge does not publish discovery events to the absent
service. Native/egui and Unity are unchanged.

## Verification

`node --test integrations/dsh-trajectory/index.test.mjs`

`go test -tags fts5 -short ./pkg/eventlog ./pkg/storage/sqlite ./pkg/storage/postgres ./pkg/storage/backend ./pkg/server ./cmd/looms`

For the optional real SDK smoke, install the pinned peer packages into an
isolated temporary npm directory and run:

```sh
DSH_RUNTIME_MODULE_DIR=/absolute/path/to/isolated-npm-dir \
  go test -tags fts5 ./pkg/server -run TestTrajectoryGatewayAuthorizationAndRetry -v
```

The smoke creates synthetic root and child sessions and passes them through
the published DSH v4 JSONL implementation into a real local gRPC/HTTP gateway
and disposable SQLite archive. It does not invoke an external model or use
private history.
