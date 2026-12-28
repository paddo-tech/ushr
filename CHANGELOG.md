# Changelog

This file lists each tagged release, from the git tags and commit history.
The history in this repository starts at v0.2.4.

## Unreleased

- The controller takes `client_ip_header` (or `USHR_CLIENT_IP_HEADER`): the
  header in which your edge proxy reports the requester's address. The login
  rate limit and the approval page use it. The default stays `Fly-Client-IP`.

## v0.2.18 — 2026-11-13

- The docker driver takes a `devices` list and passes each entry to the runner
  container with `--device`. With Docker, set `devices: [/dev/kvm]` and add
  the host's numeric kvm GID to `group_add`, after the docker GID, to give
  jobs a hardware-accelerated emulator. `deploy/linux/README.md` has the
  rootless Podman settings. Before, the driver had no option to pass a host
  device to the runner container.

## v0.2.17 — 2026-10-28

- When a cleanup pass falls short while the host is above its free-space
  floor, the agent runs the drain-gated steps the next time the host is idle.
  Before, these steps ran only below the floor, so a host that stayed just
  above it kept its unused images and refused jobs from time to time.
- Operators can request a full disk cleanup from the host card on the
  dashboard. The agent runs every cleanup step. If running jobs block the
  drain-gated steps, the agent runs them when the host goes idle, and only
  then reports the cleanup done.

## v0.2.16 — 2026-10-11

- fix(sshrunner): when the runner release lookup fails, Mac hosts use the
  newest verified runner archive in their cache. Before, an exhausted
  unauthenticated GitHub API limit made every Mac job fail after a restart.

## v0.2.15 — 2026-10-11

- The scaleset source serves repo targets. Declare `scale_sets` under a
  `repos` entry to give a personal-account repo a repo-level scale set. In
  scaleset mode, every org and repo target must declare `scale_sets`.
- The scaleset source fills the action cache. On each job-completed
  message, the agent finds the job in its workflow run by runner name and
  reads its log.
- `ushr init --scale-set NAME` rewrites workflow `runs-on` targets to the
  scale set's name.

## v0.2.14 — 2026-10-10

- Each host caches public GitHub Action archives and shares them read-only
  with every runner through `ACTIONS_RUNNER_ACTION_ARCHIVE_CACHE`, so jobs
  skip re-downloading actions. The poll source fills the cache from each
  job's log. v0.2.12 and v0.2.13 shipped the cache, but every fill failed.
- fix(actioncache): take the job owner from its scope. Fill errors now log
  as warnings.

## v0.2.13 — 2026-10-09

- Releases sign `checksums.txt` with keyless cosign and publish an SBOM for
  each archive.
- The installer verifies the cosign signature when cosign is installed.
- fix: re-offer a job when GitHub gives its runner a different job.
  GitHub assigns a JIT runner to any queued job with matching labels. The
  job the runner was minted for then stayed queued with no runner. The agent
  now reports when its runner takes a job, and the control plane frees the
  offered job for a new offer. The poller re-reports every queued job on
  each pass. The agent drops a job only when a pass with no failed GitHub
  call did not report it. Upgrade the control plane before the agents. To
  roll the control plane back, see deploy/fly/README.md.

## v0.2.10 — 2026-09-29

- fix(docker): reclaim the default builder's cache on exclusive hosts.
  Scale-set jobs carry no repo, so builds used the daemon's default builder.
  Its cache grew until the host refused work.

## v0.2.9 — 2026-09-28

- feat(setup): let hosted hosts finish GitHub setup from any browser.
  The browser and the runner host can be different machines. Each GitHub App
  gets its own webhook endpoint, bound to the host's token and scope.
- fix(setup): retry transient install checks and surface webhook lookup
  faults. Network errors and GitHub rate limits no longer end the install wait.
  A database fault no longer answers webhooks as a bad signature.

## v0.2.8 — 2026-09-28

- fix(telemetry): keep dispatch attempts and job events distinct.

## v0.2.7 — 2026-09-28

- fix(update): preserve recovery and allow explicit retries.

## v0.2.6 — 2026-09-27

- fix(agent): retry temporary release server failures.

## v0.2.5 — 2026-09-27

- feat(agent): update hosts without interrupting active jobs.

## v0.2.4 — 2026-09-27

- feat: enable shared self-hosted runner pools.
