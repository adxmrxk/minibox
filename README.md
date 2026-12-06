# minibox

minibox runs untrusted jobs on Linux, safely, and can spread them across several machines.

It's meant for CI runners and build servers. Those machines run code nobody on the team
wrote: pull requests, third-party build scripts, test suites that misbehave. A single bad
job can eat all the memory, fork-bomb the host, read another job's files, hang forever, or
phone home to the internet. minibox gives each job its own box with real limits, and a
coordinator that queues jobs and hands them to whichever machine should run them.

I wanted something lighter than Docker. Docker needs a daemon on every runner, and that
daemon runs as root and has a large attack surface. minibox is a few small programs.

## What's in it

- **`minibox`** (Rust) runs one job in its own box.
- **`mbd`** (Go) is the coordinator. It takes jobs over HTTPS, keeps the queue, and requeues
  work when a machine goes quiet.
- **`mbagent`** (Go) runs on each worker. It asks for work, runs it with `minibox`, and
  reports back. It's the worker program, not an AI agent.
- **`mbctl`** (Go) runs jobs on a coordinator, follows their output, and downloads results.
  It also lists local runs and reads their logs.
- **`mbhook`** (Go) receives GitHub webhooks and runs the tests for each pull request.

## Features

**Isolation**

- Each job gets its own PID, mount, UTS, IPC, and network namespace.
- Root inside a job is an unprivileged user on the host (uid 100000) with no capabilities.
- A seccomp allow-list lets a job make only the system calls ordinary programs need. `mount`,
  `ptrace`, `bpf`, and the rest fail.
- `no_new_privs` is set, so setuid binaries can't gain power.
- If the runner dies, its jobs die with it.

**Filesystem**

- Run against a plain directory (`--rootfs`) or a named image (`--image`).
- Writes go to a copy-on-write layer that is deleted after the job, so the image stays clean.
- Import an image from a tarball, pull one by URL with a SHA-256 check, or pull from a
  registry such as Docker Hub. Layer digests are checked and whiteouts are applied.
- Mount host folders with `-v`. A folder owned by another user is shown to the job as
  writable through an idmapped mount, and its owner on the host doesn't change.

**Limits and networking**

- Memory (`--mem`), CPU share (`--cpus`), and process count (`--pids`) use cgroups v2.
- `--timeout` kills a job when it runs too long. The run is recorded as `timed_out`.
- Networking is `isolated` by default (loopback only). `bridge` gives the job an address on
  `minibox0` with NAT to the internet. `host` shares the host network, for trusted jobs only.

**Jobs through the cluster**

- Submit, list, show, and follow jobs from the command line with `mbctl`.
- Output appears while a job runs. Each job's log is the tail of its output.
- **Caches:** a named folder the agent keeps between jobs of the same user, mounted at
  `/cache`. Use it for downloaded dependencies. Users never share caches.
- **Artifacts:** whatever a job writes to `/out` is packed into a `.tar.gz` (up to 64 MB
  compressed) and kept on the coordinator's disk. Download it with `mbctl artifact`.
- **Pipelines:** a list of steps that run in order. A step starts only when the one before it
  succeeded. The first failure ends the pipeline. The coordinator checks running pipelines
  every 30 seconds, so one stalled by a crash moves on by itself.

**Cluster**

- The coordinator serves HTTPS only. Each user has a token and sees only their own jobs.
- Each agent has its own token and can only act under its own name.
- Two agents can never be given the same job.
- A job held by an agent that stops polling goes back to the queue for another agent. That
  means a job can run more than once if its machine dies partway through, so make build
  steps safe to repeat.
- State lives in etcd. The coordinator can restart without losing jobs, and the cluster keeps
  working if one etcd member fails. If quorum is lost, the API returns `503`.
- `GET /metrics` exposes job counts, online agents, and slot use in Prometheus format.

**GitHub**

- `mbhook` checks GitHub's signature on each webhook, then runs the configured commands for
  each opened or updated pull request, and each push to a branch.
- Results are posted back to the commit as a `minibox` status check.
- Only the repositories in its config file are tested.

## Quick start

Linux is required. On Windows, use WSL2 with Ubuntu. Most commands need root.

```bash
cargo build --release
cd mbctl
go build -o ../bin/mbctl .
go build -o ../bin/mbd ./cmd/mbd
go build -o ../bin/mbagent ./cmd/mbagent
go build -o ../bin/mbhook ./cmd/mbhook
cd ..

# one job on one machine, from Docker Hub
sudo ./target/release/minibox image pull-registry alpine alpine:3.20
sudo ./target/release/minibox run --image alpine --mem 512 --timeout 600 -- cat /etc/alpine-release
./bin/mbctl ps
```

For a cluster, see [docs/multi-machine.md](docs/multi-machine.md). The short version:

```bash
# coordinator, with etcd running and a TLS certificate
./bin/mbd --addr :8787 --tls-cert mbd.crt --tls-key mbd.key \
    --client-tokens clients.txt --agent-tokens agents.txt \
    --etcd http://127.0.0.1:2379

# each worker, as root, with its own token
sudo ./bin/mbagent --server https://coordinator:8787 --ca mbd.crt \
    --token "$WORKER_TOKEN" --name host-a --slots 4 --minibox /usr/local/bin/minibox
```

Then submit work with `mbctl`, using your user token:

```bash
export MB_SERVER=https://coordinator:8787 MB_CA=mbd.crt MB_TOKEN=$USER_TOKEN

./bin/mbctl submit --image alpine --wait -- sh -c 'cat /etc/alpine-release'
./bin/mbctl jobs
./bin/mbctl show job-3
```

The image name is the local name you imported or pulled (`alpine` above), not the tag.

## Working with jobs

Live output and results:

```bash
# start a job and follow its output until it finishes
./bin/mbctl submit --image alpine --wait -- sh -c 'for i in 1 2 3; do echo step $i; sleep 1; done'

# a job that writes results to /out, then download them
./bin/mbctl submit --image alpine --artifacts -- sh -c 'mkdir -p /out && make report > /out/report.txt'
./bin/mbctl artifact job-4 -o report.tar.gz
```

Caches for dependencies:

```bash
./bin/mbctl submit --image alpine --cache deps -- sh -c 'ls /cache || true; touch /cache/done'
```

Pipelines. The file holds a list of steps:

```json
{
  "steps": [
    {"image": "alpine", "cmd": ["sh", "-c", "echo build"]},
    {"image": "alpine", "cmd": ["sh", "-c", "echo test"]},
    {"image": "alpine", "cmd": ["sh", "-c", "echo deploy"]}
  ]
}
```

```bash
./bin/mbctl pipeline run pipeline.json       # prints the pipeline ID
./bin/mbctl pipeline show pipe-9             # each step and its status
```

A few things to know:

- Caches live on the agent under `--cache-dir` (default `/var/lib/minibox/cache`). Put that
  folder on a path that isn't inside a home directory. A job's user can't read through a
  folder that only its owner can open, and the job will fail to start.
- Writable folders (`/cache` and `/out`) are owned by uid 100000 on the host, which is the
  job's root. The agent sets this up, so you don't need to.
- Artifacts over 64 MB compressed aren't kept. The job's log says so.

## GitHub integration

Create a config file, for example `mbhook.json`:

```json
{
  "listen": ":9000",
  "coordinator": "https://coordinator:8787",
  "ca": "mbd.crt",
  "repos": {
    "your-org/your-repo": {
      "image": "alpine",
      "commands": ["make test"],
      "mem_mb": 1024,
      "timeout_secs": 900
    }
  }
}
```

Run it with three environment variables:

```bash
MB_WEBHOOK_SECRET='the secret you gave GitHub' \
MB_TOKEN="$USER_TOKEN" \
MB_GITHUB_TOKEN="$GITHUB_TOKEN" \
./bin/mbhook --config mbhook.json
```

Then add a webhook to the repository. Set the payload URL to your server's `/webhook`, the
content type to `application/json`, the secret to the same value, and choose the pull request
and push events. GitHub needs a public address. Serve `mbhook` over HTTPS by adding
`"tls_cert"` and `"tls_key"` to the config, or put it behind a reverse proxy that does.

What the job does, in order:

1. Installs git if the image doesn't have it. This works on Alpine-based images. Other
   images must include git.
2. Clones the repository from GitHub, fetches the pull request's commit when there is one,
   and checks out the exact commit.
3. Runs your commands. The job succeeds only if every command does.

Set `MB_GITHUB_TOKEN` to a token that can write commit statuses. Without it, `mbhook` logs the
results and doesn't post them.

Security notes:

- Anyone who can open a pull request can get its code run in the box, including code that
  changes your commands. The box is isolated, but with `"net": "bridge"` (the default) it has
  network access. Only test repositories you trust with that. The clone step needs network, so
  this isn't off by default.
- Only repositories listed in the config are run.

## Limits

- Artifacts are kept in one folder on the coordinator (`--artifact-dir`, default
  `/var/lib/minibox/artifacts`). If you run several coordinators, they must share that folder.
- Jobs are at-least-once. A job can run again after a machine fails, so it may not be run exactly once.
- The webhook's pull request jobs can reach the network, as described above.

## Commands

```
minibox run [--image NAME | --rootfs DIR] [--net isolated|bridge|host]
            [--mem MB] [--cpus N] [--pids N] [--timeout SECS]
            [-v HOST:GUEST[:ro]] [-e KEY=VALUE] [-w DIR] -- CMD...
minibox image import NAME TARBALL
minibox image pull NAME URL [--sha256 HEX]
minibox image pull-registry NAME REF
minibox image ls

mbctl ps | prune | logs ID                  # local runs on this machine
mbctl submit [flags] [--wait] -- CMD...     # queue a job on a coordinator
                                            #   flags: --image --mem --cpus --pids --timeout
                                            #   --net -w --cache NAME --artifacts -e K=V
mbctl jobs | show ID | follow ID
mbctl artifact ID [-o FILE]
mbctl pipeline run FILE.json | show ID
                                            # coordinator flags, or MB_SERVER, MB_CA, MB_TOKEN:
                                            #   --server URL --ca FILE --token TOKEN

mbd --addr ADDR --tls-cert FILE --tls-key FILE --client-tokens FILE --agent-tokens FILE \
    --etcd URLS [--etcd-ca FILE] [--prefix /mbd] [--artifact-dir DIR]
mbd token-hash                  # reads a token on stdin, prints the hash for a token file
kill -HUP <mbd pid>             # reload the token files without a restart

mbagent --server URL --ca FILE --token AGENT_TOKEN --name NAME [--slots N]
        [--minibox PATH] [--cache-dir DIR]

mbhook --config FILE            # env: MB_WEBHOOK_SECRET, MB_TOKEN, MB_GITHUB_TOKEN
```

API, with user tokens unless noted: `POST /v1/jobs`, `GET /v1/jobs`, `GET /v1/jobs/{id}`,
`GET /v1/jobs/{id}/artifact`, `POST /v1/pipelines`, `GET /v1/pipelines/{id}`. Agents use
`POST /v1/agents/poll`, `POST /v1/jobs/{id}/report`, `POST /v1/jobs/{id}/log`, and
`POST /v1/jobs/{id}/artifact`. `GET /metrics` needs no token.

There's no web interface. Everything goes through the command line or the HTTP API.

## Requirements

- Linux or WSL2, running as root, with cgroups v2 and user namespaces enabled.
- Kernel 5.12 or newer and util-linux 2.39 or newer if you want volumes owned by other users.
- `iproute2` and `iptables` for bridge networking.
- `tar`, `chown`, and `curl` for image commands.
- `openssl` to make the coordinator's certificate.
- etcd 3.4 or newer for the coordinator.
- Go 1.26 to build `mbd`, `mbagent`, `mbctl`, and `mbhook`. Rust (stable) for `minibox`.

## Tests

| Suite | What it checks |
| --- | --- |
| `cargo test --release` | Argument parsing, registry reference parsing, address allocation |
| `go test ./...` with `ETCD_ENDPOINTS` set | The store against a real etcd: claims, requeue after a lease expires, pipelines, artifacts, live logs, owner filtering, restart, metrics. Also the agent's artifact handling and the webhook |
| `tests/smoke.sh` | Isolation, limits, rootfs, networking, the allow-list, overlay images, volume ownership, logs, timeouts |
| `tests/registry.sh` | Pulls `alpine:3.20` from Docker Hub, runs it, checks the digest path |
| `tests/private-registry.sh` | Pulls from a local HTTPS registry that needs a login, refuses bad credentials, rejects a corrupted layer |
| `tests/cluster.sh` | Coordinator and agent over HTTPS: auth, per-user isolation, TLS refusal, real jobs |
| `tests/multihost.sh` | A second host in its own network namespace, and failover when a host dies |
| `tests/etcd-cluster.sh` | Three TLS etcd members: leader loss, quorum loss (503), recovery, durability |
| `tests/bench.sh` | Startup overhead per job |
| `tests/load.sh` | Simulated agents against one coordinator: throughput, latency, coordinator CPU |

The shell suites run as root. The multi-host test simulates a second machine, and the etcd
test runs all three members on one computer. Neither has been run across separate physical
machines yet. [docs/multi-machine.md](docs/multi-machine.md) lists what still needs checking.
