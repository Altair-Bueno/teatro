//! What `Stock` does with its messages, each turn run on a stage.

use stock_reservations::Books;
use stock_reservations::INITIAL_UNITS;
use stock_reservations::Ledger;
use stock_reservations::Reserve;
use stock_reservations::Stock;
use teatro_postcard::Postcard;
use teatro_test::Shared;
use teatro_test::Stage;
use teatro_test::wire::CodecCheck;

#[tokio::test]
async fn an_order_takes_its_units_or_is_rejected_whole() {
    let mut stage = Stage::<Stock>::new("apples".to_owned())
        // Fails the test if a message or reply could not cross silos.
        .codec_check(CodecCheck::builder().codec(Postcard).build());

    for (order, units) in [(1, INITIAL_UNITS - 2), (2, 3), (3, 2)] {
        stage
            .on(Reserve { order, units })
            .replies(())
            .run_async::<Shared>()
            .await;
    }

    stage
        .on(Books)
        .replies(Ledger {
            left: 0,
            accepted: vec![1, 3],
            rejected: vec![2],
        })
        .only_reads()
        .run_async::<Shared>()
        .await;
}
