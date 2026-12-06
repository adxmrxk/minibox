# minibox

minibox runs untrusted jobs on Linux, safely, and can spread them across several machines.

It's meant for CI runners and build servers. Those machines run code nobody on the team
wrote: pull requests, third-party build scripts, test suites that misbehave. A single bad
job can eat all the memory, fork-bomb the host, read another job's files, hang forever, or
phone home to the internet. minibox gives each job its own box with real limits, and a
coordinator that queues jobs and hands them to whichever machine should run them.

I wanted something lighter than Docker. Docker needs a daemon on every runner, and that
daemon runs as root and has a large attack surface. minibox is three small programs.

## What's in it

- **`minibox`** (Rust) runs one job in its own box.
- **`mbd`** (Go) is the coordinator. It takes jobs over HTTPS, keeps the queue, and requeues
  work when a machine goes quiet.
- **`mbagent`** (Go) runs on each worker. It asks for work, runs it with `minibox`, and
  reports back. It's the worker program, not an AI agent.
- **`mbctl`** (Go) is a local tool for listing runs, reading logs, and cleaning up.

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

**Cluster**

- The coordinator serves HTTPS only. Each user has a token and sees only their own jobs.
- Each agent has its own token and can only act under its own name.
- Two agents can never be given the same job.
- A job held by an agent that stops polling goes back to the queue for another agent.
- State lives in etcd. The coordinator can restart without losing jobs, and the cluster keeps
  working if one etcd member fails. If quorum is lost, the API returns `503`.
- `GET /metrics` exposes job counts, online agents, and slot use in Prometheus format.

## Quick start

Linux is required. On Windows, use WSL2 with Ubuntu. Most commands need root.

```bash
cargo build --release
cd mbctl
go build -o ../bin/mbctl .
go build -o ../bin/mbd ./cmd/mbd
go build -o ../bin/mbagent ./cmd/mbagent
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

# submit a job with your user token
curl --cacert mbd.crt -X POST https://coordinator:8787/v1/jobs \
  -H "Authorization: Bearer $USER_TOKEN" -H 'Content-Type: application/json' \
  -d '{"image":"alpine","cmd":["sh","-c","make test"],"mem_mb":512,"timeout_secs":600}'
```

The image name is the local name you imported or pulled (`alpine` above), not the tag.

## Commands

```
minibox run [--image NAME | --rootfs DIR] [--net isolated|bridge|host]
            [--mem MB] [--cpus N] [--pids N] [--timeout SECS]
            [-v HOST:GUEST[:ro]] [-e KEY=VALUE] [-w DIR] -- CMD...
minibox image import NAME TARBALL
minibox image pull NAME URL [--sha256 HEX]
minibox image pull-registry NAME REF
minibox image ls

mbctl ps | prune | logs ID

mbd --addr ADDR --tls-cert FILE --tls-key FILE --client-tokens FILE --agent-tokens FILE \
    --etcd URLS [--etcd-ca FILE] [--prefix /mbd]
mbd token-hash                  # reads a token on stdin, prints the hash for a token file
kill -HUP <mbd pid>             # reload the token files without a restart

mbagent --server URL --ca FILE --token AGENT_TOKEN --name NAME [--slots N] [--minibox PATH]
```

API: `POST /v1/jobs`, `GET /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/agents/poll`,
`POST /v1/jobs/{id}/report`, and `GET /metrics` (no token needed).

There's no web interface. Everything goes through the command line or the HTTP API.

## Requirements

- Linux or WSL2, running as root, with cgroups v2 and user namespaces enabled.
- Kernel 5.12 or newer and util-linux 2.39 or newer if you want volumes owned by other users.
- `iproute2` and `iptables` for bridge networking.
- `tar`, `chown`, and `curl` for image commands.
- `openssl` to make the coordinator's certificate.
- etcd 3.4 or newer for the coordinator.
- Go 1.26 to build `mbd`, `mbagent`, and `mbctl`. Rust (stable) for `minibox`.

## Tests

| Suite | What it checks |
| --- | --- |
| `cargo test --release` | Argument parsing, registry reference parsing, address allocation |
| `go test ./...` with `ETCD_ENDPOINTS` set | The store against a real etcd: claims, requeue after a lease expires, owner filtering, restart, metrics |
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
