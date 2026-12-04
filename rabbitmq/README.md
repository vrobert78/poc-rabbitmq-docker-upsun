# rabbitmq application source root

The `rabbitmq` application in `.upsun/config.yaml` runs the official
[`rabbitmq`](https://hub.docker.com/_/rabbitmq) image as a `docker:1` app. Upsun needs
a source root per application, and this directory keeps the PHP app out of the
RabbitMQ build.

Upsun copies this directory to the root of the image filesystem, so `start.sh` is
`/start.sh` in the container. The app's start command, `sh /start.sh`, runs it: it
writes the RabbitMQ config and starts the broker. `compose.yaml` mounts the same
file at the same path.
