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
Sending 300 orders one way...
All 300 are sent.
43 of 300 orders counted
91 of 300 orders counted
139 of 300 orders counted
Crashing now.
```

The second run sends nothing, and finishes the orders the first one left:

```text
147 of 300 orders counted
160 of 300 orders counted
210 of 300 orders counted
258 of 300 orders counted
297 of 300 orders counted
300 of 300 orders counted
apples: 75 orders accepted, 25 rejected, 0 units left
pears: 75 orders accepted, 25 rejected, 0 units left
plums: 75 orders accepted, 25 rejected, 0 units left
Every order was counted exactly once.
```

The numbers on the way differ from run to run. The last four lines do not. If
an order were missing or counted twice, the program would end with an error that
starts with `MISMATCH`.

`--send` forgets the runs before it. Without it nothing is sent.

## Read it

1. [`src/lib.rs`](src/lib.rs), the grain: one `Stock` per product, with a
   handler that takes 50 ms. It never asks whether it saw an order before. Its
   only part in that is the `settled` field, which `Virtual::settled` hands to
   the runtime to fill in, and which is saved with the books, in the same write.
2. [`src/main.rs`](src/main.rs), the program. The channel is three lines of the
   wiring: `through outbox:` in `routes!`, `shared::channel` and the grain that
   holds its log. The rest of the setup is there because a channel encodes its
   messages as for another silo, so even a silo that is alone needs a network.
3. [`tests/stock.rs`](tests/stock.rs), the grain's logic tested without a silo.

## Without the channel

The same grain without it takes the same orders, and they wait in its mailbox,
in memory. A crash loses every one that had not run, although its sender heard
`Ok`. To see it, delete `through outbox:` from `routes!` in `src/main.rs`
(cargo then warns that `outbox` is never read), then run:

```sh
cargo run -p stock-reservations -- --send 300
# press Ctrl-C a few seconds after "All 300 are sent."
cargo run -p stock-reservations
```

One such run ended like this:

```text
95 of 300 orders counted
apples: 31 orders accepted, 0 rejected, 89 units left
pears: 32 orders accepted, 0 rejected, 87 units left
plums: 32 orders accepted, 0 rejected, 87 units left
Error: "MISMATCH: 205 orders missing, 0 counted twice"
```

The channel is not free: each message is encoded and written to the log before
its sender goes on.

## Try

- Kill the program with `kill -9` or Ctrl-C at any moment, as often as you like,
  and run it again without `--send`.
- Kill it while it still sends. The orders not yet sent are gone, as nobody took
  them. The last lines may count one order more than the program noted, such as
  `13 of 12`: the channel had stored it, and the process died before noting so.
- Run it once more after it finished: nothing is left to do, and the books are
  the same.
- Send 3600 orders. A channel keeps 1024 messages for one grain unless told
  otherwise, and refuses more: the program stops with `Error: Refused(Other)`. Those it
  took still run when you start it again.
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
