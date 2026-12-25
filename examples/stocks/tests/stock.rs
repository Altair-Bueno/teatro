//! The stock's own logic, run without a silo.

use core::time::Duration;

use stocks::ExchangeApi;
use stocks::FORGET_AFTER;
use stocks::Fetch;
use stocks::Fetched;
use stocks::Price;
use stocks::Quote;
use stocks::REFRESH;
use stocks::REFRESH_EVERY;
use stocks::Refresh;
use stocks::Stock;
use stocks::StockApi;
use stocks::Stop;
use teatro::grain::GrainId;
use teatro::messaging::CallError;
use teatro::system::reminder::Schedule;
use teatro_test::Stage;

fn schedule() -> Schedule {
    Schedule::every(REFRESH_EVERY).starting_after(Duration::ZERO)
}

fn quote(number: u64) -> Quote {
    Quote {
        number,
        cents: 100 * number,
        took: Duration::ZERO,
    }
}

#[test]
fn a_refresh_asks_the_exchange_and_the_price_is_what_it_answered_last() {
    let mut stage = Stage::<Stock>::new("ACME".to_owned());
    // The first reader sets the reminder and does not wait for a price.
    stage
        .on(Price)
        .sets_reminder(REFRESH, schedule())
        .replies(None)
        .run();

    let me = GrainId::<StockApi>::new("ACME".to_owned());
    let exchange = GrainId::<ExchangeApi>::new("ACME".to_owned());
    stage
        .fire(REFRESH)
        .calls_into::<_, _, _, Fetched>(&exchange, Fetch { number: 1 }, &me, ())
        .run();

    stage.on(Fetched(Ok(quote(2)))).run();
    // Neither a failure nor an overtaken answer replaces it.
    stage.on(Fetched(Err(CallError::NoReply))).run();
    stage.on(Fetched(Ok(quote(1)))).run();
    stage.on(Price).replies(Some(quote(2))).run();
}

#[test]
fn a_stock_nobody_asks_for_forgets_its_reminder_until_the_next_reader() {
    let mut stage = Stage::<Stock>::new("ACME".to_owned());
    stage.on(Price).sets_reminder(REFRESH, schedule()).run();

    let me = GrainId::<StockApi>::new("ACME".to_owned());
    let exchange = GrainId::<ExchangeApi>::new("ACME".to_owned());
    let fetches = |stage: &mut Stage<Stock>, number| {
        stage
            .deliver(Refresh)
            .calls_into::<_, _, _, Fetched>(&exchange, Fetch { number }, &me, ())
            .run();
    };
    // A reader in between starts the count anew.
    fetches(&mut stage, 1);
    stage.on(Price).run();
    for number in 2..2 + u64::from(FORGET_AFTER) {
        fetches(&mut stage, number);
    }
    stage.deliver(Refresh).forgets(REFRESH).run();

    stage.on(Price).sets_reminder(REFRESH, schedule()).run();
}

#[test]
fn a_stopped_stock_forgets_its_reminder_and_fetches_nothing_more() {
    let mut stage = Stage::<Stock>::new("ACME".to_owned());
    stage.on(Price).sets_reminder(REFRESH, schedule()).run();
    let me = GrainId::<StockApi>::new("ACME".to_owned());
    let exchange = GrainId::<ExchangeApi>::new("ACME".to_owned());
    stage
        .fire(REFRESH)
        .calls_into::<_, _, _, Fetched>(&exchange, Fetch { number: 1 }, &me, ())
        .run();

    stage.on(Stop).forgets(REFRESH).run();
    // A refresh that was already on its way fetches nothing.
    stage.deliver(Refresh).run();
    // The answer to the fetch before that still counts.
    stage.on(Fetched(Ok(quote(1)))).run();
    stage
        .on(Price)
        .sets_reminder(REFRESH, schedule())
        .replies(Some(quote(1)))
        .run();
}
