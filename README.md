# POC: RabbitMQ super streams on Upsun with the official Docker image

> **Proof of concept.** This is not an official Upsun product or a supported setup. Test it against your
> own needs before you rely on it in production.

Goal: replace the managed `rabbitmq` service with the official
[`rabbitmq`](https://hub.docker.com/_/rabbitmq) image, run as an Upsun
[`docker:1` application](https://developer.upsun.com/docs/add-services/docker-images),
so that the stream plugin can be enabled. Then prove from a PHP/Symfony app that
[super streams](https://www.rabbitmq.com/docs/streams#super-streams) work end to end.

```
.upsun/config.yaml        app (php:8.5, Symfony 8.1) + rabbitmq (docker:1, rabbitmq:4.4.1-management)
compose.yaml              the same two containers locally, under the docker:1 runtime constraints
rabbitmq/start.sh         RabbitMQ start script, run by Upsun and by compose
app/                      Symfony app: verifier, demo commands, status endpoints
```

## Status

| Where | Result |
|---|---|
| Upsun (region ch-1, RabbitMQ app at 0.5 CPU / 1408 MB) | **20/20 checks pass**, over SSH and on `/verify`. The app reaches AMQP 5672 and streams 5552 on `rabbitmq.internal`. Stream data survives a RabbitMQ restart (3 partitions recovered, 200/200 messages read back) |
| Local, `docker compose` (read-only image, uid 10000, overridden `HOME`, 0.5 CPU / 1408 MB, like Upsun) | **20/20 checks pass**, all PHPUnit tests pass, data survives a broker restart |
| `upsun app:config-validate` | valid |

## How the RabbitMQ app is set up

The `docker:1` runtime runs the image inside the app container. A few of its properties, observed on
Upsun, drive this config:

| Runtime property | Consequence here |
|---|---|
| When the image and Upsun set the same environment variable, **Upsun's value wins**. Upsun sets `HOME=/app`, so RabbitMQ starts with `HOME=/app`, not the image's `HOME=/var/lib/rabbitmq` | Erlang writes its cookie file to `$HOME`, and `/app` doesn't exist in the image, so RabbitMQ failed at boot: `Failed to create cookie file '/app/.erlang.cookie': enoent` (no such file or directory). The start script sets `HOME=/var/lib/rabbitmq` again before it starts RabbitMQ. Other images can hit the same problem with any variable Upsun also sets. |
| The app's source root (`rabbitmq/`) is copied to the **root of the image filesystem** | `rabbitmq/start.sh` is `/start.sh` in the container, so the start command is `sh /start.sh`. A file there would replace an image file at the same path; the image has no `/start.sh`. |
| Image filesystem is **read-only**, process runs as **uid 10000** | `/etc/rabbitmq` cannot be edited. The start script writes `rabbitmq.conf` and `enabled_plugins` (adding `rabbitmq_stream`, `rabbitmq_stream_management`) to `/tmp` and points RabbitMQ at them with `RABBITMQ_CONFIG_FILE` / `RABBITMQ_ENABLED_PLUGINS_FILE`. The image entrypoint only switches user when run as root, so uid 10000 works as is. |
| Without `web.commands.start`, the `http` endpoint goes to the **first** port the image declares with `EXPOSE` | For `rabbitmq:*-management` that is 15671 (management over TLS, unused), so a start command is required. The start script moves the management API onto `$PORT`, so the `http` endpoint and the relationship serve it. |
| No separate network namespace | RabbitMQ binds 5672 (AMQP) and 5552 (streams) directly in the app container. Related apps reach every port RabbitMQ listens on, at `rabbitmq.internal`. The declared `http` endpoint is the port that routes can send external traffic to. So the start script keeps epmd (4369), Erlang distribution (25672) and Prometheus metrics (15692) on loopback: whoever reaches the distribution port with the Erlang cookie can run code on the broker, and the metrics need no login. |
| No memory or CPU limit is visible in the container's cgroup | RabbitMQ would size its memory alarm from the host's memory, many times the container's 1408 MB, and run one Erlang scheduler per host CPU, so the kernel would kill it under load before the alarm fires. The start script reads the container's memory and CPU from `/run/config.json`, sets `total_memory_available_override_value` and the scheduler count (`+S`), and logs them: `Container limits: memory 1408000000 bytes, Erlang schedulers 1`. In compose they come from the cgroup. |
| Writable: `/tmp`, `/run`, `/var/log` and mounts | Data (messages, stream segments, offsets, Erlang cookie) is on the `/var/lib/rabbitmq` mount, on local disk. Logs go to the console (`log.file = false`). |
| Node name comes from the hostname | Pinned to `RABBITMQ_NODENAME=rabbit@localhost`: the data directory is named after the node and must survive redeploys. The name also has to resolve to loopback, where epmd listens. |

Other choices:

- **Credentials**: `RMQ_PASSWORD` if set (e.g. a sensitive project variable `env:RMQ_PASSWORD`), otherwise
  derived from `PLATFORM_PROJECT_ENTROPY`. The start script and the PHP app derive the same value, so no
  secret is committed. The user (`RMQ_USER`, set once in `.upsun/config.yaml`) comes from a definitions file
  that RabbitMQ imports at **every boot**, so a new `RMQ_PASSWORD` reaches the broker at the next restart,
  and changing a variable restarts the app. Renaming `RMQ_USER` adds a user and leaves the old one. The
  `guest` user does not exist. The start script stops with a message if it can't derive the password, if
  `RMQ_USER` or `RMQ_PASSWORD` contains a quote, a backslash or a control character, or if
  `RMQ_ADVERTISED_HOST` or `PORT` is not a host name or a port number.
- **Stream advertised host** is `rabbitmq.internal`, the name the app reaches the container by.
  Stream clients connect to the host the broker advertises for partition leaders. If it were the
  container hostname, official clients (Java, Go, .NET) could not reach it. It is
  `<relationship name>.internal`: renaming the app's `rabbitmq` relationship means changing it too.
- **Data on local disk**: the `/var/lib/rabbitmq` mount uses `source: instance`, a disk local to the
  container. It survives restarts, redeploys and resizes, and Upsun keeps it when the app moves to another
  host. RabbitMQ advises against network file systems for its data, and `storage` mounts are NFS. The
  instance disk is a fixed 8 GB that `resources:set` can't change: keep stream retention below that (the
  demo streams keep 100 MB per partition). The app needs no network storage (`--storage rabbitmq:0`).
  Upsun backups include this disk: restoring a backup brought back a deleted super stream with all its
  messages.
- **Memory and CPU**: sized from the container, not the host (see the table above). After a resize
  (`upsun resources:set`), RabbitMQ restarts and picks up the new size.
- **Status endpoints**: `/` and `/verify` create and delete streams, so on Upsun (`APP_ENV=prod`) they
  return 404 unless `POC_VERIFY_TOKEN` is set and sent as `Authorization: Bearer <token>`. Locally
  (`APP_ENV=dev`) they are open while the token is empty.
- **Metrics**: the `rabbitmq_prometheus` plugin serves metrics on loopback only. Read them from the
  RabbitMQ app's SSH shell: `upsun ssh --app rabbitmq -- curl -s localhost:15692/metrics`.
- **No public route** to RabbitMQ. Only the app reaches it, through its relationship.
- **Image pinned** to `4.4.1-management`: a moving tag is not re-pulled on redeploy.

## Run locally

```sh
docker compose up -d --build
docker compose exec app php bin/console app:super-stream:verify   # full end-to-end verification
docker compose exec app php bin/phpunit                           # unit + integration tests
open http://localhost:8000/         # connectivity probe (JSON), open in dev while POC_VERIFY_TOKEN is empty
open http://localhost:8000/verify   # full verification (JSON)
open http://localhost:15672/        # management UI, poc / c4dc1020dbb6a702eb3336cca62e368b
```

`compose.yaml` runs the broker the way Upsun does: read-only image, uid 10000, tmpfs on `/tmp`,
`/run` and `/var/log`, a volume on `/var/lib/rabbitmq`, `$PORT` for the management API, the same container
size, and the same start script. Both containers derive the password from the same
`PLATFORM_PROJECT_ENTROPY` value, as on Upsun, so the integration tests fail if the two derivations ever
differ. The ports are published on `127.0.0.1` only.

## Deploy on Upsun

```sh
upsun login
upsun project:create            # or use an existing project / environment
git init && git add . && git commit -m "RabbitMQ super streams POC"
upsun project:set-remote <project-id>
upsun push
upsun resources:set --size rabbitmq:1 --storage rabbitmq:0   # data is on the 8 GB instance disk, not on network storage
upsun ssh --app app -- php bin/console app:super-stream:verify --probe   # step 1: can the app reach 5672/5552?
upsun ssh --app app -- php bin/console app:super-stream:verify           # step 2: full verification

# The / and /verify endpoints need a token on Upsun. Keep it: a sensitive variable cannot be read back.
TOKEN=$(openssl rand -hex 16)
upsun variable:create --level project --name env:POC_VERIFY_TOKEN --value "$TOKEN" --sensitive true --visible-build false
upsun redeploy
curl -H "Authorization: Bearer $TOKEN" "$(upsun url --primary --pipe)verify"
```

Watch single-active-consumer rebalancing live (three terminals):

```sh
upsun ssh --app app -- php bin/console app:super-stream:consume orders     # member 1
upsun ssh --app app -- php bin/console app:super-stream:consume orders     # member 2: partitions split
upsun ssh --app app -- php bin/console app:super-stream:produce orders --count=300 --interval=0.5
# when member 1 leaves (--duration, default 120 s) member 2 takes over its partitions at the stored offset;
# after Ctrl+C it resumes from the last periodic store (every 5 s), so a few messages are re-delivered
```

RabbitMQ logs: `upsun log --app rabbitmq app`. `upsun ssh --app rabbitmq` opens a shell in
the Upsun container that runs the image, not in the image itself, so `rabbitmqctl` isn't available there.

## What `app:super-stream:verify` checks

| Check | Proves |
|---|---|
| `tcp.amqp`, `tcp.stream` | the app container reaches 5672 and 5552 on the RabbitMQ app |
| `management.overview`, `management.plugins` | RabbitMQ 4.4.1 is up, the stream listener is on 5552, `rabbitmq_stream` is enabled. The plugin list comes with the node statistics, which RabbitMQ first collects up to 5 s after it starts: the check waits up to 10 s for them |
| `stream.handshake`, `stream.advertised-host` | stream protocol authentication, and the advertised host is the one the app can reach |
| `superstream.create`, `.partitions`, `.topology`, `.metadata` | `CreateSuperStream` over the stream protocol: partitions, `Route`, direct exchange with `x-super-stream`, bindings with `x-stream-partition-order`, leaders |
| `publish.stream` | 300 messages over the stream protocol, hash-routed (MurmurHash3, seed 104729, as the official clients do), all confirmed |
| `publish.amqp091` | 60 messages via `basic.publish` to the super stream exchange (php-amqplib), all acked, none unroutable |
| `consume.stream` | every partition read from `first`: all 360 messages, each key on its hash partition, per-key order kept, no duplicates. AMQP 0.9.1 headers arrive as AMQP 1.0 application properties |
| `consume.amqp091` | the same 360 messages read with `x-stream-offset=first` over AMQP 0.9.1 |
| `offset.tracking` | `StoreOffset` / `QueryOffset` round trip on the broker |
| `sac.single-member` | single active consumer: one group member is active on all partitions |
| `sac.rebalance` | a second member joins: each partition has exactly one active member. New messages go only to the active member |
| `sac.failover` | the first member leaves: the second takes over all partitions and consumes new messages |
| `sac.delivery-guarantee` | across rebalance and failover the group consumed every message, with none re-delivered (offsets handed over) |

The run uses a throwaway super stream and deletes it at the end (`--keep` keeps it).

PHP has no maintained client for the stream protocol, so `app/src/Stream/` contains a small one:
framing, SASL PLAIN, super stream commands, publish with confirms, credit-based subscribe, offset
tracking, consumer updates, and an AMQP 1.0 message codec. It is enough for a POC. It is not a
production client: no TLS, no reconnection, no compressed sub-entry batches. Production
consumers would rather use an official client (Java, Go, .NET, Python, Rust, Node) in a worker.

## Open risks

1. The docs list Meilisearch and n8n as the only images verified on Upsun Cloud. RabbitMQ works in this
   POC, but it is not on that list.
2. **Updates are on the project.** The managed service gets patch updates from Upsun. This image is pinned,
   so RabbitMQ, Erlang and OS security fixes only arrive when someone changes the tag. Watch RabbitMQ
   releases and the image's tags. Like the managed service, it is a single node: no clustering, no replication.
3. RabbitMQ CLI tools need `HOME=/var/lib/rabbitmq` too, to find the Erlang cookie.
4. **Never run more than one instance** of the `rabbitmq` app. Each instance would start its own broker
   instead of joining a cluster, and the app reaches them all through `rabbitmq.internal`. A producer and a
   consumer could then land on different brokers, each with part of the data. A cluster would need a shared
   Erlang cookie, a unique node name per instance and the inter-node ports open between instances, and
   this setup has none of them.
5. The app connects as the default user, which is a RabbitMQ **administrator** (tag `administrator`, all
   permissions on `/`): if the app is compromised, so is the whole broker. That is fine for this POC. In
   production, give the app its own user with only what it needs (write and read on its streams, configure
   only if it declares them, the `management` tag only if it reads the management API), and keep the
   administrator for operations.
6. The data disk is a fixed 8 GB. When its free space falls under `disk_free_limit` (50 MB by default),
   RabbitMQ blocks publishers. Size stream retention (`max-length-bytes`, `max-age`) to stay well below 8 GB.

## License

[Apache-2.0](LICENSE).
