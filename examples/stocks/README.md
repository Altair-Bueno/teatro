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
round  symbol   price  quote   read took  fetch took
    1  ACME         -      -     1519 us           -
    1  GLOBEX       -      -      339 us           -
    1  HOOLI        -      -      284 us           -
    2  ACME    452.39      1      163 us      303 ms
    2  GLOBEX  151.71      1      187 us      303 ms
    2  HOOLI   124.80      1       84 us      303 ms
    3  ACME    452.32      2      163 us      305 ms
    3  GLOBEX  150.69      2       91 us      305 ms
    3  HOOLI   123.36      2       89 us      305 ms
    4  ACME    451.53      3      166 us      301 ms
    4  GLOBEX  152.38      3      163 us      301 ms
    4  HOOLI    (nobody asks)
    5  ACME    449.82      4      160 us      300 ms
    5  GLOBEX  153.22      4      155 us      300 ms
    5  HOOLI    (nobody asks)
    6  ACME    447.96      5      155 us      302 ms
    6  GLOBEX  151.27      5       95 us      302 ms
    6  HOOLI    (nobody asks)
    7  ACME    446.71      6      176 us      302 ms
    7  GLOBEX  150.10      6       88 us      301 ms
    7  HOOLI    (nobody asks)
    8  ACME    446.44      7      171 us      300 ms
    8  GLOBEX  150.41      7      111 us      300 ms
    8  HOOLI    (nobody asks)
    9  ACME    445.11      8      164 us      302 ms
    9  GLOBEX  149.92      8      105 us      300 ms
    9  HOOLI    (nobody asks)
   10  ACME    443.57      9      204 us      302 ms
   10  GLOBEX  149.06      9      137 us      300 ms
   10  HOOLI   122.35      5      299 us      302 ms
   11  ACME    443.01     10      163 us      304 ms
   11  GLOBEX  149.36     10       87 us      304 ms
   11  HOOLI   121.04      6       79 us      304 ms
   12  ACME    444.22     11      153 us      300 ms
   12  GLOBEX  149.46     11      125 us      300 ms
   12  HOOLI   120.06      7       93 us      300 ms
Silo drained.
```

## How to read it

- `price` and `quote` are what the grain held when asked. `quote` counts the
  fetches, so it shows how fresh the price is. Round 1 has none yet: the reader
  did not wait for the first fetch.
- `read took` is the time the reader waited. `fetch took` is what the exchange
  spent on the quote shown. The read times vary with the machine, and the first
  ones include activating the grains.
- Nobody asks for `HOOLI` in rounds 4 to 9. In round 10 it answers with an old
  quote, and in round 11 it has moved on: the reminder is back.
- The exchange walks at random from a fixed seed, so quote 3 of `ACME` has the
  same price in every run. Which quote a row shows depends on timing.

## Read the code

1. [`src/lib.rs`](src/lib.rs): the `Stock` grain and the pinned `Exchange`. A
   refresh does not await the exchange. It sends the question with `call_into`,
   so the answer comes back as a message of its own and the stock keeps serving
   reads in between. `Refresh` is in a private interface, so only the grain's
   reminder sends it.
2. [`src/main.rs`](src/main.rs): a standalone silo on tokio with the grains, the
   reminders and a clock, and the loop that prints the table. Before it drains,
   it sends every stock `Stop`, which forgets the reminder and tells how many
   fetches are still open. While some are, it sends the exchange `Settle`, a
   writing turn, which waits for the quotes being fetched.
3. [`tests/stock.rs`](tests/stock.rs): the stock's logic, without a silo, an
   exchange or a clock.

## Try

- Set `LATENCY` in `src/main.rs` to two seconds: reads stay as fast, the first
  three rounds have no price, and each quote shows up two rounds later.
- Set `FORGET_AFTER` in `src/lib.rs` to 100: `HOOLI` comes back in round 10 with
  quote 9 instead of an old one.
- Change `SEED` in `src/main.rs`: other prices.
- Add `client.request(&stock, stocks::Refresh).await?;` to `price` in
  `src/main.rs`: it does not compile, because the interface does not accept that
  message.

## Limits

- Reminders are kept in memory and end with the process, and so do the prices. A
  silo without a network encodes nothing, so it cannot keep reminders in a durable
  store. So that its drain is clean, the program first stops every stock.
- A fetch that fails leaves the last price in place, with nothing but the `quote`
  number to tell how old it is.
