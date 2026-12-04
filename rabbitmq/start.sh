# RabbitMQ start script for the official rabbitmq image.
#
# The start command of the `rabbitmq` application in .upsun/config.yaml runs it as
# `sh /start.sh`: Upsun copies the app's source root (this directory) to the root of
# the image filesystem. compose.yaml mounts it at the same path, so the local stack
# boots RabbitMQ the way Upsun does.
#
# Why a script at all: on Upsun the image root filesystem is read-only and runs
# as uid 10000, so /etc/rabbitmq cannot be edited. The config and the enabled
# plugins list (which adds rabbitmq_stream) are written to /tmp instead.
set -eu

fail() {
  echo "start.sh: $*" >&2
  exit 1
}

# The platform environment is applied over the image one, so HOME is the outer
# container's (/app). Erlang writes its cookie to $HOME: point it at the data mount.
export HOME=/var/lib/rabbitmq

# Credentials: RMQ_PASSWORD when set, otherwise derived from the project entropy
# (the PHP app derives the same value, so no secret has to be committed).
rmq_user=${RMQ_USER:-poc}
if [ -z "${RMQ_PASSWORD:-}" ]; then
  : "${PLATFORM_PROJECT_ENTROPY:?set RMQ_PASSWORD or PLATFORM_PROJECT_ENTROPY}"
  RMQ_PASSWORD=$(printf "%s" "${PLATFORM_PROJECT_ENTROPY}rabbitmq" | sha256sum | cut -c1-32)
  # set -e misses a sha256sum failure inside the pipeline: check the result instead.
  [ ${#RMQ_PASSWORD} -eq 32 ] || fail "could not derive the password from PLATFORM_PROJECT_ENTROPY"
fi
rmq_password=$RMQ_PASSWORD
unset RMQ_PASSWORD
# Both go into a JSON file below.
case "$rmq_user$rmq_password" in
  *[\"\\]* | *[[:cntrl:]]*) fail "RMQ_USER and RMQ_PASSWORD can't contain quotes, backslashes or control characters" ;;
esac

# These two values go into rabbitmq.conf: a newline in either would add config lines.
advertised_host=${RMQ_ADVERTISED_HOST:-$(hostname)}
management_port=${PORT:-15672}
case "$advertised_host" in
  "" | *[!A-Za-z0-9.-]*) fail "RMQ_ADVERTISED_HOST must be a host name, got: $advertised_host" ;;
esac
case "$management_port" in
  "" | *[!0-9]*) fail "PORT must be a port number, got: $management_port" ;;
esac

conf=/tmp/rabbitmq
mkdir -p "$conf"
chmod 700 "$conf"
# The user comes from a definitions file that RabbitMQ imports at every boot, so a
# new RMQ_PASSWORD reaches the broker at the next restart. RABBITMQ_DEFAULT_USER and
# RABBITMQ_DEFAULT_PASS would apply on the first boot only, with an empty data
# directory. Renaming RMQ_USER adds a user and leaves the old one in place.
cat > "$conf/definitions.json" <<EOF
{
  "vhosts": [{"name": "/"}],
  "users": [{"name": "$rmq_user", "password": "$rmq_password", "tags": ["administrator"]}],
  "permissions": [{"user": "$rmq_user", "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"}]
}
EOF
# Related apps reach every port this container listens on, so Prometheus metrics
# (no login) stay on loopback: read them from this app's SSH shell.
cat > "$conf/rabbitmq.conf" <<EOF
listeners.tcp.default = 5672
stream.listeners.tcp.default = 5552
stream.advertised_host = $advertised_host
stream.advertised_port = 5552
management.tcp.port = $management_port
prometheus.tcp.ip = 127.0.0.1
load_definitions = $conf/definitions.json
log.console = true
log.file = false
EOF
# Size RabbitMQ from its container, not from the host it runs on. On Upsun the
# container limits are in /run/config.json, and no limit is visible in the cgroup;
# compose sets them in the cgroup (v2). Without them RabbitMQ would size its memory
# alarm from the host memory and run one Erlang scheduler per host CPU.
# Upsun gives memory in MB, read as 10^6 bytes to stay on the safe side.
limits=$(grep -o "\"limits\": *{[^}]*}" /run/config.json 2>/dev/null | head -n 1)
mem_mb=$(echo "$limits" | sed -n "s/.*\"memory\": *\([0-9][0-9]*\).*/\1/p")
cpus=$(echo "$limits" | sed -n "s/.*\"cpu\": *\([0-9][0-9.]*\).*/\1/p")
cpu_max=$(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo max)
if [ -n "$mem_mb" ]; then
  mem_bytes=$((mem_mb * 1000000))
else
  mem_bytes=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
fi
if [ -n "$cpus" ]; then
  schedulers=${cpus%%.*}
  case "$cpus" in *.*[1-9]*) schedulers=$((${schedulers:-0} + 1)) ;; esac
elif [ "${cpu_max%% *}" != max ]; then
  schedulers=$(( (${cpu_max%% *} + ${cpu_max##* } - 1) / ${cpu_max##* } ))
else
  schedulers=
fi
case "$mem_bytes" in
  "" | max | *[!0-9]*) mem_info="none found, RabbitMQ sizes itself from the host memory" ;;
  *) mem_info="$mem_bytes bytes"; echo "total_memory_available_override_value = $mem_bytes" >> "$conf/rabbitmq.conf" ;;
esac
# A single node needs epmd (4369) and Erlang distribution (25672) only for the
# CLI tools, which run in this container. Keep both on loopback: whoever reaches
# the distribution port with the Erlang cookie can run code on the broker.
# This needs a node name that resolves to loopback: RABBITMQ_NODENAME=rabbit@localhost,
# set in .upsun/config.yaml and compose.yaml.
export ERL_EPMD_ADDRESS=127.0.0.1
erl_args="-kernel inet_dist_use_interface {127,0,0,1}"
if [ -n "$schedulers" ]; then
  [ "$schedulers" -ge 1 ] || schedulers=1
  erl_args="$erl_args +S $schedulers:$schedulers"
fi
export RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="$erl_args"
echo "[rabbitmq_management,rabbitmq_prometheus,rabbitmq_stream,rabbitmq_stream_management]." > "$conf/enabled_plugins"
export RABBITMQ_CONFIG_FILE="$conf/rabbitmq.conf"
export RABBITMQ_ENABLED_PLUGINS_FILE="$conf/enabled_plugins"

echo "Starting RabbitMQ as uid $(id -u): AMQP :5672, streams :5552, management :$management_port"
echo "Container limits: memory $mem_info, Erlang schedulers ${schedulers:-not limited (one per host CPU)}"
exec docker-entrypoint.sh rabbitmq-server
