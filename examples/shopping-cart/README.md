# Shopping cart

A small web shop. Its one idea: **the state of a grain outlives the process**.
Fill a cart, stop the program, start it again, and the cart is still there.

Modelled on the Orleans sample
[ShoppingCart](https://github.com/dotnet/orleans/tree/main/samples/ShoppingCart).

It has two kinds of grain, both kept in a SQLite file with `teatro-turso`:

- a `Product` for each product, which owns its stock;
- a `Cart` for each shopper.

Neither is created or loaded by hand: sending to a name is enough, and the silo
reads the grain from the file first.

## Run it

```sh
cargo run -p shopping-cart
```

Nothing else has to be installed or running. After cargo's own lines it prints:

```text
Shop open at http://127.0.0.1:3000
Press Ctrl-C to close it.
```

Open <http://127.0.0.1:3000/alice> and add something. Press Ctrl-C:

```text
Silo drained.
```

Run it again and open <http://127.0.0.1:3000/alice/cart>.

**There is no login.** The name in the URL is the shopper, so `/alice` and
`/bob` in two windows are two shoppers, and anyone who can reach the server can
be either. It listens on `127.0.0.1` only. To use another address or port, pass
it: `cargo run -p shopping-cart -- 127.0.0.1:8080`.

The data is in `.data/shopping-cart.db` at the root of the repository. To start
over, stop the program and remove `.data/shopping-cart.db*`. One program at a
time can use the file: a second one fails to start.

## How adding and removing work

teatro has no transaction across grains, and the cart and the product are saved
one after the other. The order is chosen so that **the carts never hold more
units than the shop has** (unless you lower a stock in the code):

- **Add:** the cart asks the product to reserve a unit. The product saves the
  reservation before it answers, and only then does the cart take the unit.
- **Remove:** the cart drops the product and saves, and only then are the units
  released. The web handler makes these two calls, because a cart that released
  them within its own turn would do so before it was saved.

The limit: **a unit can be lost**. If the two saves stop halfway, because the
program dies, the second one fails, or the browser drops the connection during
a remove, the unit stays reserved although no cart holds it, and nothing gives
it back. A real shop would keep reservations with an expiry, or compare them
with the carts from time to time.

There is also no checkout, and carts never expire.

`Cart` calls `Product`, and `Product` calls nobody, so the two cannot end up
waiting for each other.

## Read it

1. [`src/lib.rs`](src/lib.rs), the grains and the catalogue. It does not know
   about the web or about where grains are stored.
2. [`src/main.rs`](src/main.rs), the silo: the database, the grains, the web
   server, and the drain after Ctrl-C.
3. [`src/web.rs`](src/web.rs), the pages. They are rendered on the server with
   [maud](https://maud.lambda.xyz/), with plain forms and no JavaScript. Each
   form is answered with a redirect, so reloading does not send it again.
4. [`tests/shop.rs`](tests/shop.rs), the grains' logic tested without a silo.

## Try

- **Compete for the last one.** Open `/alice` and `/bob` in two windows. Add
  the poster in one, then in the other without reloading. The second shopper
  reads "Sorry, someone else got the last one."
- **Kill it** with `kill -9` instead of Ctrl-C after filling a cart: the cart
  is still there, as each turn was saved before it was answered.
- **Lose a unit.** In `remove` in `src/web.rs`, put `std::process::abort();`
  before `if quantity > 0`. Add the poster, then remove it: the program dies.
  Start it again: the cart is empty, and the poster is sold out.
- **Restock.** Change the poster's `stock` to 2 in `src/lib.rs`: one more is
  left, as the file stores how many are reserved, not how many are left.
