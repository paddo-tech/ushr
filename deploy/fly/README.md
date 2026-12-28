# Deploy the control plane to Fly (cp.ushr.io)

The hosted, **keyless** control plane: it schedules on agent-reported metadata
and never holds a GitHub key. Always-on in `iad`, Postgres-backed dispatch store.

## One-time

```bash
fly auth login
fly apps create ushr-cp2                      # or edit `app` in fly.toml

# Secrets (not baked into the image):
fly secrets set USHR_DISPATCH_DSN="postgres://…/ushr?sslmode=require" -a ushr-cp2
```

The DSN enables per-agent **enrollment**, which satisfies the non-loopback
auth requirement — so leave `USHR_TOKEN` **unset** here. Do not set a static
token alongside enrollment: it is an unscoped cross-tenant master key, and the
control plane refuses to start with both (see `RequireScopedAuth`). Agents
authenticate by running `ushr login`, not a shared token.

## Deploy

```bash
fly deploy -c deploy/fly/fly.toml --dockerfile deploy/fly/Dockerfile
```

The app has no public IP. Give it a private one, and route `cp.ushr.io` in a
Cloudflare Tunnel to `http://ushr-cp2.flycast`:

```bash
fly ips allocate-v6 --private -a ushr-cp2
fly secrets set TUNNEL_TOKEN=… -a ushr-cp2-tunnel
fly deploy -c deploy/fly/tunnel.toml
```

`USHR_CLIENT_IP_HEADER` is `CF-Connecting-IP` because Cloudflare sets it on each
request. Behind a different proxy, name the header that proxy sets.

Health: `https://cp.ushr.io/healthz` → 200.

## Roll back past the `started` dispatch state

A control plane with the `started` state keeps a started row and a new row for
the same job. An older control plane rebuilds a full unique index on
`(lower(org), job_id)` at boot, and it fails to start if such pairs exist. It
also does not know the `started` state. A running controller writes new
started rows at any time, so no controller may run between the cleanup and the
older controller's start.

1. Stop every controller machine. Scale to zero, not `fly machine stop`:
   `auto_start_machines` restarts a stopped machine on the next agent poll.

   ```bash
   fly scale count 0 -a ushr-cp2
   fly machine list -a ushr-cp2      # must list no started machine
   ```

2. Run the cleanup against the database:

   ```sql
   BEGIN;
   -- A started row that shares its job with another row: drop the started one.
   -- Its runner still finishes; the done report for it becomes a no-op.
   DELETE FROM dispatches s
   WHERE s.state = 'started'
     AND EXISTS (SELECT 1 FROM dispatches o
                 WHERE o.id <> s.id AND lower(o.org) = lower(s.org) AND o.job_id = s.job_id);
   UPDATE dispatches SET state = 'claimed' WHERE state = 'started';
   COMMIT;
   ```

3. Check out the older release tag and deploy it with the command under
   Deploy. Keep the app at zero machines until this deploy starts one.
4. Scale back to the machine count from before step 1 (two in production,
   `fly scale count 2 -a ushr-cp2`), and check `/healthz`.

Agents keep their dispatches while the control plane is down. They retry their
reports and resume polling when it returns.

## Point the Linux-box agent at it

Enroll the box from its terminal:

```bash
ushr login --control-plane https://cp.ushr.io
```

This writes `~/.config/ushr/credentials.yaml` (controller URL, per-agent token,
agent name). Restart the agent (`systemctl --user restart ushr-agent`). It polls GitHub with
its own key, reports queues to cp.ushr.io, mints JIT locally, and provisions —
the control plane never sees a credential.

## Neon

Any Postgres works; Neon is the chosen host (owner role, same region `iad`). The
store creates its `dispatches` table on first connect — no migration step. To
verify state: `select id, agent, state, org, job_id from dispatches;`.
