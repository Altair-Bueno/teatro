# Clustering

Several silos, one `Hello` grain for each name: **where a grain lives does not
show**. Modelled on the Orleans sample
[BasicClustering](https://github.com/dotnet/orleans/tree/main/samples/BasicClustering).

The grain is the one of [`hello-world`](../hello-world), unchanged, and so are
the two calls that greet it and count its greetings. Only the program around it
differs. NATS is all the infrastructure: it keeps the state of the grains,
tells which silo holds each grain and carries the messages between silos.

## Run it

In two terminals, from the root of the repository:

```sh
mise run example-clustering --name silo-a
```

```sh
mise run example-clustering --name silo-b
```

The task starts the `nats` daemon that [`mise.toml`](../../mise.toml) declares,
on `127.0.0.1:4222`, and leaves it running: `pitchfork stop nats` stops it. To
use another server (nats-server 2.14 or later, with `JetStream`):

```sh
cargo run -p clustering -- --name silo-a --nats 127.0.0.1:4222
```

Then type commands: `greet NAME`, `count NAME`, `quit` or `crash`.

## What to look at

A silo prints `grain activated` when a grain starts on it, and `grain retired`
when the grain leaves it. That tells where each grain lives.

Type, in this order:

1. `greet Alice` in the first terminal, then in the second;
2. `greet Bob` in the second, then in the first;
3. `count Alice` and `quit` in the first;
4. `greet Alice` in the second.

The first terminal shows:

```text
silo-a: ready. Type `greet NAME`, `count NAME`, `quit` or `crash`.
greet Alice
DEBUG grain activated grain="example.hello" key="Alice" new=true
Hello, Alice! This is greeting #1.
greet Bob
Hello, Bob! This is greeting #2.
count Alice
Greetings received by Alice: 2
quit
DEBUG grain retired grain="example.hello" key="Alice" handed_back=0
 INFO silo drained silo="silo-a"
```

Meanwhile, in the second terminal:

```text
silo-b: ready. Type `greet NAME`, `count NAME`, `quit` or `crash`.
greet Alice
Hello, Alice! This is greeting #2.
greet Bob
DEBUG grain activated grain="example.hello" key="Bob" new=true
Hello, Bob! This is greeting #1.
greet Alice
DEBUG grain activated grain="example.hello" key="Alice" new=false
Hello, Alice! This is greeting #3.
```

- Each grain started on the silo that greeted it first: Alice on `silo-a`, Bob
  on `silo-b`. The other silo got the same answers, with one count, through the
  network.
- `quit` drains `silo-a`: it lets Alice finish, and releases her. The next
  greeting activates her on `silo-b`, where she loads her count (`new=false`).

State moves because the silos share the store. With a store of each silo's own,
such as the in-memory one of `hello-world`, Alice would start again from zero
on the other silo.

## Read it

[`src/main.rs`](src/main.rs) is all the code. Compare it with that of
[`hello-world`](../hello-world/src/main.rs): the silo gains a network (links and
a directory) and swaps the memory store for a NATS one, while the calls behind
`greet` and `count` are the same.

## Try

### Kill the silo that holds a grain

Start both again, `greet Gina` in the second terminal, wait half a minute, then
type `crash` there (or `kill -9` it). Nothing is drained: the first silo does
not know that the other is gone, only that it does not answer. `greet Gina`
there:

```text
silo-a: call refused
 WARN frame lost grain=0x5cce7e49b0f6737e request=0xdddaaea03bd80185 kind=Call(0) ...
```

Each greeting waits up to 30 seconds (the response timeout) and fails, until
the lease of the dead silo lapses. Ask again. About a minute after the crash
(57 seconds in one run):

```text
DEBUG grain activated grain="example.hello" key="Gina" new=false
Hello, Gina! This is greeting #2.
```

The wait comes from the default settings, which this example keeps: a lease of
30 seconds (`ClusterConfig::lease`), renewed every 10, and what the NATS
directory allows on top of it (`DirectoryConfig::ttl_margin`, 15 seconds). A
silo that dies within its first seconds is waited for longer, about 70 seconds
(`DirectoryConfig::start_allowance`).

### Restart the dead silo

Start `silo-b` again after a crash, under the same name. It takes the place of
the run that died, so its grains are free at once. Never run two silos under
one name at the same time: a grain may then run on both.

### Pipe the commands in

The end of the input quits, as `quit` does:

```sh
printf 'greet Dora\ncount Dora\n' | cargo run -q -p clustering -- --name silo-p
```

## What a crash loses

The `Hello` grain is saved before its greeting is answered, so a greeting that
you saw answered is counted, as long as NATS keeps what it confirmed. A
greeting under way when its silo dies may or may not be counted, and a caller on
another silo gets an error. See "What is promised" in the rustdoc of `teatro-silo`
(`cargo doc --open -p teatro-silo`).

## Limits

- One NATS server with one copy of each record: if it loses its disk, the
  counts are lost. By default it confirms writes before they reach the disk.
- Counts stay in NATS from one run to the next. They are under `.data/nats`
  with the mise task.
- Silos log nothing about each other joining or leaving.
