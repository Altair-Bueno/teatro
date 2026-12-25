//! What the grains of the shop do with their messages, each turn run on a
//! stage.

extern crate alloc;

use alloc::collections::BTreeMap;

use shopping_cart::Add;
use shopping_cart::Available;
use shopping_cart::Cart;
use shopping_cart::Close;
use shopping_cart::Lines;
use shopping_cart::Open;
use shopping_cart::Password;
use shopping_cart::PasswordHash;
use shopping_cart::Product;
use shopping_cart::ProductApi;
use shopping_cart::Register;
use shopping_cart::Release;
use shopping_cart::Remove;
use shopping_cart::Reserve;
use shopping_cart::Session;
use shopping_cart::User;
use shopping_cart::Whose;
use teatro::grain::GrainId;
use teatro::persistence::Persistence;
use teatro_test::Shared;
use teatro_test::Stage;

#[test]
fn a_product_is_not_reserved_beyond_its_stock() {
    // The shop has one poster.
    let mut stage = Stage::<Product>::new("poster".to_owned());

    stage.on(Reserve).replies(true).run::<Shared>();
    stage.on(Reserve).replies(false).run::<Shared>();
    stage.on(Available).replies(0).only_reads().run::<Shared>();

    stage
        .on(Release { quantity: 1 })
        .replies(())
        .run::<Shared>();
    stage.on(Available).replies(1).only_reads().run::<Shared>();
}

#[test]
fn a_cart_takes_only_what_the_product_grants() {
    let mug = GrainId::<ProductApi>::new("mug".to_owned());
    let add = || Add {
        product: "mug".to_owned(),
    };
    let remove = || Remove {
        product: "mug".to_owned(),
    };
    let mut stage = Stage::<Cart>::new("alice".to_owned());

    for granted in [true, true, false] {
        stage
            .on(add())
            .calls(&mug, Reserve, Ok(granted))
            .replies(granted)
            .run::<Shared>();
    }
    stage
        .on(Lines)
        .replies(BTreeMap::from([("mug".to_owned(), 2)]))
        .only_reads()
        .run::<Shared>();

    // Removing tells the caller how many units to release, and only once.
    stage.on(remove()).replies(2).run::<Shared>();
    stage.on(remove()).replies(0).run::<Shared>();
}

#[test]
fn a_name_is_taken_once_and_keeps_its_first_password() {
    let hash = |phc: &str| PasswordHash(phc.to_owned());
    let mut stage = Stage::<User>::new("alice".to_owned());

    for (password, registered) in [("first", true), ("second", false)] {
        stage
            .on(Register {
                password: hash(password),
            })
            .replies(registered)
            .run::<Shared>();
    }
    stage
        .on(Password)
        .replies(Some(hash("first")))
        .only_reads()
        .run::<Shared>();
}

#[test]
fn a_session_ends_by_time_and_by_closing() {
    let mut stage = Stage::<Session>::new("key".to_owned());

    // The second open does not make it somebody else's.
    for (user, expires) in [("alice", 100), ("bob", 500)] {
        stage
            .on(Open {
                user: user.to_owned(),
                expires,
            })
            .replies(())
            .run::<Shared>();
    }
    for (now, user) in [(99, Some("alice")), (100, None)] {
        stage
            .on(Whose { now })
            .replies(user.map(str::to_owned))
            .only_reads()
            .run::<Shared>();
    }

    stage
        .on(Close)
        .replies(())
        .persists(Persistence::Clear)
        .run::<Shared>();
    stage
        .on(Whose { now: 99 })
        .replies(None)
        .only_reads()
        .run::<Shared>();
}
