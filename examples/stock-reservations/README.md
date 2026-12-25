# Stock reservations

Orders reserve units of a product. The program sends them one way, faster than
they can be worked through, and you kill it halfway.

It shows one idea, the **persistent channel**: a one-way message is stored in a
log before its sender hears `Ok`, and stays there until its effect is saved.
After a crash of the process the silo goes on where it stopped, and each order
takes effect once. The grain has no code for this beyond one field and the
method that hands it to the silo.

## Run it

```sh
cargo run -p stock-reservations -- --send 300 --crash-after 100
cargo run -p stock-reservations
```

Nothing else has to be installed or running: the grains and the channel's log
are SQLite files in `.data/stock-reservations`, under the directory you run it
from. After cargo's own lines the first run prints this, and aborts:

```text
 INFO sending one way orders=300
 INFO all sent orders=300
 INFO orders counted counted=27 sent=300
 INFO orders counted counted=51 sent=300
 INFO orders counted counted=75 sent=300
 INFO orders counted counted=99 sent=300
 INFO orders counted counted=123 sent=300
 INFO crashing now
```

The second run sends nothing, and finishes the orders the first one left:

```text
 INFO orders counted counted=123 sent=300
 INFO orders counted counted=135 sent=300
 INFO orders counted counted=154 sent=300
 INFO orders counted counted=194 sent=300
 INFO orders counted counted=218 sent=300
 INFO orders counted counted=242 sent=300
 INFO orders counted counted=266 sent=300
 INFO orders counted counted=290 sent=300
 INFO orders counted counted=300 sent=300
 INFO books product="apples" accepted=75 rejected=25 units_left=0
 INFO books product="pears" accepted=75 rejected=25 units_left=0
 INFO books product="plums" accepted=75 rejected=25 units_left=0
 INFO every order counted exactly once sent=300
 INFO silo drained
```

The numbers on the way differ from run to run. The last five lines do not. If
an order were missing or counted twice, the program would end with an error that
starts with `MISMATCH`.

`--send` forgets the runs before it. Without it nothing is sent.

## Read it

1. [`src/lib.rs`](src/lib.rs), the grain: one `Stock` per product, with a
   handler that takes 50 ms. It never asks whether it saw an order before. Its
   only part in that is the `settled` field, which `Virtual::settled` hands to
   the runtime to fill in, and which is saved with the books, in the same write.
2. [`src/main.rs`](src/main.rs), the program. The channel is three lines of
   `silo!`: `through outbox` after the `stocks`, the `outbox` field, which also
   says the codec, as a channel keeps its messages encoded, and the `log` field
   with the grain that holds its log.
3. [`tests/stock.rs`](tests/stock.rs), the grain's logic tested without a silo.

## Without the channel

The same grain without it takes the same orders, and they wait in its mailbox,
in memory. A crash loses every one that had not run, although its sender heard
`Ok`. To see it, delete `through outbox` from the `stocks` field in
`src/main.rs`, then run:

```sh
cargo run -p stock-reservations -- --send 300
# press Ctrl-C a few seconds after "all sent"
cargo run -p stock-reservations
```

One such run ended like this:

```text
 INFO orders counted counted=108 sent=300
 INFO books product="apples" accepted=36 rejected=0 units_left=78
 INFO books product="pears" accepted=36 rejected=0 units_left=78
 INFO books product="plums" accepted=36 rejected=0 units_left=78
Error: "MISMATCH: 192 orders missing, 0 counted twice"
```

The channel is not free: each message is encoded and written to the log before
its sender goes on.

## Try

- Kill the program with `kill -9` or Ctrl-C at any moment, as often as you like,
  and run it again without `--send`.
- Kill it while it still sends. The orders not yet sent are gone, as nobody took
  them. The last lines may count one order more than the program noted, such as
  `counted=13 sent=12`: the channel had stored it, and the process died before noting so.
- Run it once more after it finished: nothing is left to do, and the books are
  the same.
- Send 3600 orders. A channel keeps 1024 messages for one grain unless told
  otherwise, and refuses more: the program drains its silo, which takes about 30 s
  here, as the rest of the log cannot run meanwhile, and stops with
  `Error: Refused(Full)`. Those it took still run when you start it again.
- Set `ORDERS_PER_ATTEMPT` to 32 in `src/main.rs`: a grain then answers the
  program's questions less often, and the progress moves in larger steps.

## What it does not promise

- Only one-way messages (`post`) are kept. A call, which waits for a reply, is
  not stored and not sent again.
- "Once" is about the grain's saved state. A turn that did something outside the
  grain, such as sending an email, may run again and do it again.
- The log belongs to this silo, and what it holds runs when the silo runs.
- A message whose handler panics every time ends the process every time, until
  you deploy a mend or delete the message.
- Messages with a time to live, which these orders do not have, also need a wall
  clock that never goes back between runs.

It is modelled on the Orleans
[Messaging sample](https://github.com/dotnet/orleans/tree/main/samples/Messaging),
in which an order grain saves a reservation in an outbox before it is delivered,
and a stock grain remembers the ids it completed. Here a program sends the
orders, and the channel and `Settled` do that work.
