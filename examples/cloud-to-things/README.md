# cloud-to-things

Turning an HVAC unit on or off from a cloud API, with teatro. Cloud silos host
the API and the installations; edge silos host the devices wired to them and
drive their units. Every silo can show what it does in an OpenTelemetry viewer,
as it does it: each command is one trace, across every silo it crosses.

## Packages

| Directory    | Package                      | What it holds                                                      |
| ------------ | ---------------------------- | ------------------------------------------------------------------ |
| `api`        | `cloud-to-things-api`        | The interfaces and messages every silo and the shell share         |
| `cloud`      | `cloud-to-things-cloud`      | The cloud's grains                                                 |
| `edge`       | `cloud-to-things-edge`       | The edge's grains                                                  |
| `runtime`    | `cloud-to-things-runtime`    | What both silos share: deployment, command line, shell and tracing |
| `cloud-silo` | `cloud-to-things-cloud-silo` | The cloud silo and its `cloud` binary                              |
| `edge-silo`  | `cloud-to-things-edge-silo`  | The edge silo and its `edge` binary                                |

The grains of both sides know no silo, only the `teatro` traits and the api,
and build without `std`. The packages are members of the workspace but not
among its default ones: `cargo build --workspace` builds them, `cargo build`
does not.

## Running a cluster

[mise](https://mise.jdx.dev) installs everything needed (Rust, etcd and the
viewer) with `mise install`. Then start each of these in a terminal of its own,
from the root of the repository:

| Terminal | Command                                 | What it is                                             |
| -------- | --------------------------------------- | ------------------------------------------------------ |
| 1        | `mise run example-cloud --name cloud-a` | A cloud silo                                           |
| 2        | `mise run example-cloud --name cloud-b` | Another cloud silo, sharing the cloud's grains with it |
| 3        | `mise run example-edge --device 1`      | An edge silo, wired to the unit of device 1            |
| 4        | `mise run example-edge --device 2`      | Another edge silo, wired to device 2                   |

Each silo first starts, in the background as
[mise daemons](https://mise.jdx.dev/daemons.html), what it needs: etcd, where
silos find each other and the grains they host, and the OpenTelemetry viewer,
at <http://localhost:8000>. `mise daemons status` shows them and
`mise daemons stop` stops them.

Each silo opens a shell: `help` lists its
commands, and every command reaches grains on any silo of the cluster. `quit`
hands the silo's grains over to the others and leaves; `crash` stops it at once,
as if its process were killed.

## Logins for etcd

etcd starts open to everyone. To give the cloud silos and the edge silos etcd
users of their own, set the passwords and run the provisioning task once. The
values below are placeholders; choose your own and keep them out of the
repository:

```sh
export HVAC_ROOT_PASSWORD=root-placeholder
export HVAC_CLOUD_ETCD_USER=hvac-cloud HVAC_CLOUD_ETCD_PASSWORD=cloud-placeholder
export HVAC_EDGE_ETCD_USER=hvac-edge HVAC_EDGE_ETCD_PASSWORD=edge-placeholder
mise run example-provision
```

From then on etcd requires a login, and every silo needs the one of its kind
in its environment: the `cloud` binary reads `HVAC_CLOUD_ETCD_USER` and
`HVAC_CLOUD_ETCD_PASSWORD`, the `edge` binary `HVAC_EDGE_ETCD_USER` and
`HVAC_EDGE_ETCD_PASSWORD`, so an edge never holds the cloud's. The cloud user
may do anything within the cluster's keys. The edge user may only read the
directory, join it under a name starting with `edge-` and advertise and claim
`DeviceApi` and `SensorApi` grains: it can neither read nor write the cloud's
stored grains, nor advertise or claim other interfaces, nor touch presence.
`rm -r .data/etcd` while etcd is stopped starts over without logins.

## Things to try

Type these in any silo's shell, then find the trace in the viewer.

1. `switch 1 on`: the API asks installation 1, which tells device 1 to switch
   its unit. The device lives on the edge, so the trace crosses from a cloud
   silo to `edge-1`. The cloud does not wait for the device: its turn ends
   before the edge's begins.
2. `refresh 1`: installation 1 asks device 1 for its power without waiting for
   the answer, which comes back later as a message of its own. `known 1` shows
   it.
3. `climate`: the sensor of every device publishes its temperature on a
   topic, and the cloud's climate grain, subscribed to it, keeps the latest
   reading. `stop 1` stops device 1's sensor, and `sample 1 1000` samples it again every second.
4. `attend 9`, then `switch 9 on` and `lost`: no silo hosts device 9, so the
   command is lost; support, attending device 9, keeps it, and the viewer's
   logs show why it was lost.
5. `crash` on `cloud-a`, then `known 1` on `cloud-b`: once `cloud-a`'s lease
   ends, `cloud-b` activates the grains it held, loading their state.

## Reading a trace

Every span is one of these:

| Span      | What happened                                           |
| --------- | ------------------------------------------------------- |
| `ask`     | A message was sent, and its sender waits for the answer |
| `tell`    | A message was sent, and its sender went on              |
| `receive` | A grain handled one message: one turn                   |
| `store`   | A grain's state was saved or loaded                     |

Their fields tell the rest: `grain` and `key` say which grain handled a
message, `to` and `key` which grain it was sent to, and `request` which message
it was. The silo each span ran on is its service, so a viewer colours spans by
silo.

Grains activating and retiring, failed turns, lost messages and silos joining
or leaving are events rather than spans: the viewer shows them as logs.

## Tracing options

Every silo takes these, besides those `--help` lists:

- `--trace URL`, or `HVAC_TRACE`: where to export spans and events, over OTLP
  and gRPC. The `mise` tasks set it to `http://127.0.0.1:4317`, where the
  viewer listens. Any OpenTelemetry viewer or collector will do.
- `--trace-filter`: which targets to trace, and at what level. The default,
  `teatro=debug,teatro::cluster=info`, leaves out looking grains up and frames
  crossing between silos; `teatro=debug` shows them too.
- `--trace-every-ms`: how long spans and events wait to be exported together.
