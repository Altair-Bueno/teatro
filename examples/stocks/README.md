# Stocks

One idea: a grain that wakes itself with a reminder and serves a cached value
meanwhile.

A `Stock` grain stands for a ticker symbol. The first time somebody asks for its
price, it sets a reminder that fetches a new one every second from a slow,
simulated exchange. Readers get the price the grain already holds, so they never
wait for a fetch. After three refreshes that nobody read, the grain forgets its
reminder and can go idle. The next reader gets the old price and starts the
reminder again.

It is modelled on the Orleans
[Stocks sample](https://github.com/dotnet/orleans/tree/main/samples/Stocks).
That sample refreshes with a grain timer and calls a real price service; this one
uses a reminder and needs no network and no API key.

## Run it

```sh
cargo run -p stocks
```

Nothing else has to be installed or running. It takes about twelve seconds. After
cargo's own lines it prints:

```text
 INFO no price yet round=1 symbol="ACME" read_us=2934
 INFO no price yet round=1 symbol="GLOBEX" read_us=4624
 INFO no price yet round=1 symbol="HOOLI" read_us=3563
 INFO priced round=2 symbol="ACME" price=452.39 quote=1 read_us=290 fetch_ms=303
 INFO priced round=2 symbol="GLOBEX" price=151.71 quote=1 read_us=117 fetch_ms=301
 INFO priced round=2 symbol="HOOLI" price=124.80 quote=1 read_us=89 fetch_ms=300
 INFO priced round=3 symbol="ACME" price=452.32 quote=2 read_us=163 fetch_ms=305
 INFO priced round=3 symbol="GLOBEX" price=150.69 quote=2 read_us=105 fetch_ms=305
 INFO priced round=3 symbol="HOOLI" price=123.36 quote=2 read_us=96 fetch_ms=300
 INFO priced round=4 symbol="ACME" price=451.53 quote=3 read_us=341 fetch_ms=301
 INFO priced round=4 symbol="GLOBEX" price=152.38 quote=3 read_us=119 fetch_ms=302
 INFO nobody asks round=4 symbol="HOOLI"
 INFO priced round=5 symbol="ACME" price=449.82 quote=4 read_us=199 fetch_ms=306
 INFO priced round=5 symbol="GLOBEX" price=153.22 quote=4 read_us=181 fetch_ms=305
 INFO nobody asks round=5 symbol="HOOLI"
 INFO priced round=6 symbol="ACME" price=447.96 quote=5 read_us=170 fetch_ms=308
 INFO priced round=6 symbol="GLOBEX" price=151.27 quote=5 read_us=110 fetch_ms=305
 INFO nobody asks round=6 symbol="HOOLI"
 INFO priced round=7 symbol="ACME" price=446.71 quote=6 read_us=169 fetch_ms=306
 INFO priced round=7 symbol="GLOBEX" price=150.10 quote=6 read_us=119 fetch_ms=306
 INFO nobody asks round=7 symbol="HOOLI"
 INFO priced round=8 symbol="ACME" price=446.44 quote=7 read_us=134 fetch_ms=303
 INFO priced round=8 symbol="GLOBEX" price=150.41 quote=7 read_us=79 fetch_ms=303
 INFO nobody asks round=8 symbol="HOOLI"
 INFO priced round=9 symbol="ACME" price=445.11 quote=8 read_us=165 fetch_ms=304
 INFO priced round=9 symbol="GLOBEX" price=149.92 quote=8 read_us=87 fetch_ms=304
 INFO nobody asks round=9 symbol="HOOLI"
 INFO priced round=10 symbol="ACME" price=443.57 quote=9 read_us=154 fetch_ms=308
 INFO priced round=10 symbol="GLOBEX" price=149.06 quote=9 read_us=94 fetch_ms=303
 INFO priced round=10 symbol="HOOLI" price=122.35 quote=5 read_us=173 fetch_ms=301
 INFO priced round=11 symbol="ACME" price=443.01 quote=10 read_us=159 fetch_ms=303
 INFO priced round=11 symbol="GLOBEX" price=149.36 quote=10 read_us=90 fetch_ms=300
 INFO priced round=11 symbol="HOOLI" price=121.04 quote=6 read_us=81 fetch_ms=307
 INFO priced round=12 symbol="ACME" price=444.22 quote=11 read_us=167 fetch_ms=302
 INFO priced round=12 symbol="GLOBEX" price=149.46 quote=11 read_us=97 fetch_ms=300
 INFO priced round=12 symbol="HOOLI" price=120.06 quote=7 read_us=80 fetch_ms=302
 INFO silo drained
```

## How to read it

- `price` and `quote` are what the grain held when asked. `quote` counts the
  fetches, so it shows how fresh the price is. Round 1 has none yet: the reader
  did not wait for the first fetch.
- `read_us` is the time the reader waited. `fetch_ms` is what the exchange
  spent on the quote shown. The read times vary with the machine, and the first
  ones include activating the grains.
- Nobody asks for `HOOLI` in rounds 4 to 9. In round 10 it answers with an old
  quote, and in round 11 it has moved on: the reminder is back.
- The exchange walks at random from a fixed seed, so quote 3 of `ACME` has the
  same price in every run. Which quote a line shows depends on timing.

## Read the code

1. [`src/lib.rs`](src/lib.rs): the `Stock` grain and the pinned `Exchange`. A
   refresh does not await the exchange. It sends the question with `call_into`,
   so the answer comes back as a message of its own and the stock keeps serving
   reads in between. `Refresh` is in a private interface, so only the grain's
   reminder sends it.
2. [`src/main.rs`](src/main.rs): a standalone silo on tokio with the grains, the
   reminders and a clock, and the loop that logs the prices. Before it drains,
   it sends every stock `Stop`, which forgets the reminder. The drain itself
   waits for the quotes still being fetched, and hands them to their stocks.
3. [`tests/stock.rs`](tests/stock.rs): the stock's logic, without a silo, an
   exchange or a clock.

## Try

- Set `LATENCY` in `src/main.rs` to two seconds: reads stay as fast, the first
  three rounds have no price, and each quote shows up two rounds later.
- Set `FORGET_AFTER` in `src/lib.rs` to 100: `HOOLI` comes back in round 10 with
  quote 9 instead of an old one.
- Change `SEED` in `src/main.rs`: other prices.
- Add `client.grain::<StockApi>(symbol).request(stocks::Refresh).await?;` to the
  loop over the symbols in `src/main.rs`: it does not compile, because the
  interface does not accept that message.

## Limits

- Reminders are kept in memory and end with the process, and so do the prices. A
  silo without a network does not encode its reminders, so it cannot keep them in
  a durable store. So that its drain is clean, the program first has every stock
  forget its reminder.
- A fetch that fails leaves the last price in place, with nothing but the `quote`
  number to tell how old it is.
