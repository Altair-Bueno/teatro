# cloud-to-things

Turning an HVAC unit on or off from a cloud API, with teatro. Cloud silos host
the API and the installations; edge silos host the devices wired to them and
drive their units. The cloud silos form a cluster. An edge is not part of it:
each edge silo is a domain of its own, which the cloud and it reach through a
router, over mutual TLS. Every silo can show what it does in an OpenTelemetry
viewer, as it does it.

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

## Running it

[mise](https://mise.jdx.dev) installs everything needed (Rust, etcd and the
viewer) with `mise install`. From the root of the repository, first make the
certificates:

```sh
mise run example-provision --edge edge-1=127.0.0.1 --edge edge-2=127.0.0.1
```

Then start each of these in a terminal of its own. Terminal 1, a cloud silo:

```sh
mise run example-cloud --name cloud-a --edge-listen 127.0.0.1:7001 \
  --edge edge-1,https://127.0.0.1:7101,1 --edge edge-2,https://127.0.0.1:7102,2
```

Terminal 2, another, sharing the cloud's grains with it:

```sh
mise run example-cloud --name cloud-b --edge-listen 127.0.0.1:7002 \
  --edge edge-1,https://127.0.0.1:7101,1 --edge edge-2,https://127.0.0.1:7102,2
```

Terminal 3, the edge `edge-1`, with device 1:

```sh
mise run example-edge --device 1 --listen 127.0.0.1:7101 \
  --cloud https://127.0.0.1:7001 --cloud https://127.0.0.1:7002
```

Terminal 4, the edge `edge-2`, with device 2:

```sh
mise run example-edge --device 2 --listen 127.0.0.1:7102 \
  --cloud https://127.0.0.1:7001 --cloud https://127.0.0.1:7002
```

A cloud is told each edge as `NAME,URI,DEVICE...`: the name its certificate
carries, where its border listens, and its devices, each as `NUMBER` or
`NUMBER@INSTALLATION` (installation 1 by default). It has the installations
follow those devices and support attend to them. A name is letters, digits, `-`
and `_`, and neither `ca` nor `cloud`. A cloud silo does not start with a name
given twice or a device of two edges.

On more than one computer, a cloud silo needs two addresses the others can
reach: `--listen`, advertised with `--advertise`, for the other cloud silos,
and `--edge-listen`, advertised with `--edge-advertise`, for the edges. An edge
has `--listen` and `--advertise`.

A silo first starts, in the background as
[mise daemons](https://mise.jdx.dev/daemons.html), what it needs: etcd, where
the cloud silos find each other and the grains they host (cloud silos only),
and the OpenTelemetry viewer, at <http://localhost:8000>. `mise daemons status`
shows them and `mise daemons stop` stops them.

A silo prints what the example logs as it goes, one event a line:

```text
 INFO cloud silo started endpoint=http://127.0.0.1:56780 cluster=hvac edges=https://127.0.0.1:7001
 INFO edge silo started name=edge-1 endpoint=https://127.0.0.1:7101 database=/var/folders/jf/82bk2rgx1p75514p70njztnh0000gn/T/cloud-to-things/edges/edge-1.db
```

and `provision` one line for each certificate:

```text
 INFO wrote certificate=.data/certificates/ca.pem key=.data/certificates/ca.key
```

Each silo opens a shell, and `help` lists its commands. A cloud's shell reaches
every grain of the cluster and of the edges; an edge's only its own devices.
`quit` hands the silo's grains over and leaves; `crash` stops it at once, as if
its process were killed.

## Things to try

Type these in a cloud silo's shell.

1. `switch 1 on`: the API asks installation 1, which tells device 1 to switch
   its unit. The device lives on `edge-1`, across the border. The cloud does
   not wait for the device: its turn ends before the edge's begins.
2. `refresh 1`: installation 1 asks device 1 for its power without waiting for
   the answer, which comes back later as a message of its own. `known 1` shows
   it.
3. `climate`: the sensor of every device publishes its temperature on a
   topic, and the cloud's climate grain, subscribed to it, keeps the latest
   reading. `stop 1` stops device 1's sensor, and `sample 1 1000` samples it
   again every second.
4. `attend 9`, then `switch 9 on` and `lost`: no edge has device 9, so the
   command is lost; support, attending device 9, keeps it, and the viewer's
   logs show why it was lost. The same happens to a command for the device of
   an edge that quit.
5. `crash` on `cloud-a`, then `known 1` on `cloud-b`: once `cloud-a`'s lease
   ends, `cloud-b` activates the grains it held, loading their state.
6. Add an edge while the cloud runs: certify it with
   `mise run example-provision --edge edge-3=127.0.0.1`, start it with
   `--device 3 --listen 127.0.0.1:7103`, and type
   `edge edge-3,https://127.0.0.1:7103,3` in every cloud shell. The same
   command moves an edge, or changes its devices. `remove-edge edge-3` takes it
   out again. To move a device from one edge to another, change the one that
   has it first.

`edge` and `remove-edge` change one cloud silo, the one they are typed into:
tell each. What an edge may publish changes at once, even on connections that
are open; where the silo looks for a device changes within `--location-ms`,
half a second. Neither is kept: change the command line of the cloud silos too.

A silo records the edge before it changes anything else. If it answers that the
edge is recorded but something was not taken, type the command again; any later
`edge` or `remove-edge` completes it as well.

`remove-edge` revokes the **name**, not a certificate, and only until `edge`
adds that name again or the silo restarts, after which the certificate may
still connect but publish nothing. Adding the name again lets every certificate
of that name in, the old ones too. So replace a stolen key under a **new
name**.

## What protects what

**An edge** holds no login to etcd and is no member of the cluster, so it
cannot claim, fence or forge anything there. It holds one certificate, which
says who it is (`urn:hvac:edge:NAME`), and can do only this with it:

- publish the telemetry of the devices the cloud was told are its own, through
  a cloud silo's border. It can call no grain of the cloud, reach no
  installation, publish for no other device and call no other edge.

**The cloud** presents one certificate, `urn:hvac:cloud`. An edge's border
admits that identity alone, and lets it ask a device's power, switch it, read
its sensor, and start and stop its sampling.

**Certificates** are good for a year, or for `--days` of `provision`, and a
cloud silo ends an edge's session with its certificate. Silos read them as they
start: to renew them, run `provision` again and restart. It keeps the authority
and every certificate it is not told to renew: `--renew-cloud` renews the
cloud's, for `--cloud-host`, and `--edge NAME=HOST` that edge's, whether or not
it has one. An edge reads the dates of the cloud's certificate for every frame, so a connection left open does not outlast it.

Whoever has the authority's key, `.data/certificates/ca.key`, decides who
anybody is. `provision` puts every key into that one directory, readable by you
only. Give each machine its own certificate (`cloud.pem`, or `NAME.pem` for an
edge), that certificate's key and `ca.pem`, and nothing else.

A silo checks that a server's certificate names **the host** it dialled, not
who it is. Give each edge and each cloud silo a host of its own. On one
computer, as here, they all share `127.0.0.1`, and whoever takes over an
edge's port with another edge's certificate passes for it.

**The links inside the cloud's cluster** are plaintext and unauthenticated:
whoever reaches a cloud silo's `--listen` address can send it any message.
They listen on localhost by default, and nothing else protects them here. A
real cluster needs mutual TLS there, with an authority that signs no edge.

**etcd** starts open to everyone, and then anyone who reaches it can join the
cloud. To require a login, set the passwords and provision. The values below
are placeholders; choose your own and keep them out of the repository:

```sh
export HVAC_ROOT_PASSWORD=root-placeholder
export HVAC_CLOUD_ETCD_USER=hvac-cloud HVAC_CLOUD_ETCD_PASSWORD=cloud-placeholder
mise run example-provision --edge edge-1=127.0.0.1 --edge edge-2=127.0.0.1
```

From then on every cloud silo needs `HVAC_CLOUD_ETCD_USER` and
`HVAC_CLOUD_ETCD_PASSWORD` in its environment. That user may do anything within
the cluster's keys. The logins travel over plain `http` here, so whoever can
read that network learns them: a real cluster needs TLS to etcd. `rm -r .data/etcd` while etcd is stopped starts over
without logins.

## Reading a trace

Every span is one of these:

| Span      | What happened                                           |
| --------- | ------------------------------------------------------- |
| `ask`     | A message was sent, and its sender waits for the answer |
| `tell`    | A message was sent, and its sender went on              |
| `receive` | A grain handled one message: one turn                   |
| `store`   | A grain's state was saved or loaded                     |

A trace ends at a domain border, which sends each message anew: what the
other side does with it is a trace of its own.

Their fields tell the rest: `grain` and `key` say which grain handled a
message, `to` and `key` which grain it was sent to, and `request` which message
it was. The silo each span ran on is its service, so a viewer colours spans by
silo.

Grains activating and retiring, failed turns, lost messages and silos joining
or leaving are events rather than spans: the viewer shows them as logs.

## Tracing options

Every silo takes these, besides those `--help` lists, such as `--reply-ms`,
how long a reply may take (2 seconds), after which an edge that is gone is
reported:

- `--trace URL`, or `HVAC_TRACE`: where to export spans and events, over OTLP
  and gRPC. The `mise` tasks set it to `http://127.0.0.1:4317`, where the
  viewer listens. Any OpenTelemetry viewer or collector will do.
- `--trace-filter`: which targets to trace, and at what level. The default,
  `teatro=debug,teatro::cluster=info`, leaves out looking grains up and frames
  crossing between silos; `teatro=debug` shows them too.
- `--trace-every-ms`: how long spans and events wait to be exported together.
