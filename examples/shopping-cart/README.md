# Shopping cart

A small web shop. Its one idea: **the state of a grain outlives the process**.
Fill a cart, stop the program, start it again, and the cart is still there.

Modelled on the Orleans sample
[ShoppingCart](https://github.com/dotnet/orleans/tree/main/samples/ShoppingCart).

It has four kinds of grain, all kept in a SQLite file with `teatro-turso`:

- a `Product` for each product, which owns its stock;
- a `Cart` for each shopper;
- a `User` for each name, which holds the hash of its password;
- a `Session` for each login.

None is created or loaded by hand: sending to a key is enough, and the silo
reads the grain from the file first.

## Run it

```sh
cargo run -p shopping-cart
```

Nothing else has to be installed or running. After cargo's own lines it prints:

```text
 INFO Shop open address=127.0.0.1:3000
```

Open <http://127.0.0.1:3000>, follow **Register**, choose a name and a password
of at least 8 characters, and add something to the cart. The terminal says:

```text
 INFO registered user=alice
```

Press Ctrl-C:

```text
 INFO silo drained
```

Run it again and open <http://127.0.0.1:3000/cart>. You are still logged in, as
sessions are kept in the file too, and the cart is still there. After **Log
out**, log in with the same name and password.

It listens on `127.0.0.1` only. To use another address or port, pass it:
`cargo run -p shopping-cart -- 127.0.0.1:8080`.

The data is in `.data/shopping-cart.db` at the root of the repository. To start
over, stop the program and remove `.data/shopping-cart.db*`. One program at a
time can use the file: a second one fails to start.

## How the login works

- A name is 1 to 32 letters, digits and `-`, in lowercase: `Alice` and `alice`
  are one user. The `User` grain keeps the password as an Argon2 hash, and takes
  its name only once. Saying that a name is taken tells anyone which names
  exist.
- Logging in makes a random token, which the browser keeps in a cookie for seven
  days. The `Session` grain is keyed by the SHA-256 of the token, so the file
  never holds a token. Logging out deletes the session.
- A handler gets at a cart only through `Shopper`, which is made from a cookie
  that names an open session. The name is in no URL.
- A login with an unknown name checks the password against the hash of random
  bytes, and answers as one with a wrong password does.
- Passwords are hashed in the silo's pool for blocking work, 4 at once by
  default (`Config::hashes`), as each hash takes about 19 MiB of memory while it
  runs. 64 more wait their turn (`Config::waiting`). Past that a request waits
  for a place, and after the response timeout of 30 seconds the shop answers
  503, for a known name as for an unknown one.
- A request that changes something is refused when the browser says that it
  comes from another origin. `SameSite` alone would let another port of
  `127.0.0.1` through.

A real shop would need more:

- TLS, with the cookie marked `Secure` and named with the `__Host-` prefix.
  Passwords and cookies cross this example's connection in the clear.
- A host name that it shares with no other program. A browser sends its cookies
  to every port of a host, so a program on another port of `127.0.0.1`, opened
  in the same browser, is given the token of the session and could use it.
- A limit on login attempts. One client that sends many can keep the hashing
  busy, and everybody else waiting.
- An `idle` time for its grains, as in the `stocks` example. Each made-up cookie
  or name wakes a grain, which here stays in memory until the program ends.
- A way to reset a password, a list of leaked passwords to refuse, and a way to
  end all the sessions of a user.
- A sweep of expired sessions. Nobody is logged in by them, but their rows stay
  in the file.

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

`Cart` calls `Product`, and the other grains call nobody, so no two can end up
waiting for each other.

## Read it

1. [`src/lib.rs`](src/lib.rs), the grains and the catalogue. It does not know
   about the web or about where grains are stored.
2. [`src/main.rs`](src/main.rs), the silo: the database, the grains, the pool
   for hashing, the web server, and the drain after Ctrl-C.
3. [`src/web.rs`](src/web.rs), the pages. They are rendered on the server with
   [maud](https://maud.lambda.xyz/), with plain forms and no JavaScript. Each
   accepted form is answered with a redirect, so reloading does not send it
   again. In [`src/web/`](src/web/) are the login forms
   ([`account.rs`](src/web/account.rs)) and the cookie
   ([`session.rs`](src/web/session.rs)).
4. [`tests/shop.rs`](tests/shop.rs), the grains' logic tested without a silo,
   and [`src/tests.rs`](src/tests.rs), the pages tested on a silo.

## Try

- **Compete for the last one.** Two shoppers need two browsers, or one private
  window besides a normal one, as windows share their cookies. Register a name
  in each. Add the poster in one, then in the other without reloading. The
  second shopper reads "Sorry, someone else got the last one."
- **Kill it** with `kill -9` instead of Ctrl-C after filling a cart: the cart
  is still there, as each turn was saved before it was answered.
- **Lose a unit.** In `remove` in `src/web.rs`, put `std::process::abort();`
  before `if quantity > 0`. Add the poster, then remove it: the program dies.
  Start it again: the cart is empty, and the poster is sold out.
- **Restock.** Change the poster's `stock` to 2 in `src/lib.rs`: one more is
  left, as the file stores how many are reserved, not how many are left.
