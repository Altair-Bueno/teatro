//! A catalog lists what interfaces show on the wire, sorted and one line
//! per message; encodings list the bytes of sample values.

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro_postcard::Postcard;
use teatro_test::wire::CodecCheck;
use teatro_test::wire::Encodings;
use teatro_test::wire::WireCatalog;

#[teatro::interface(
    name = "test.snapshot.lamp",
    version = 3,
    key = u8,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
trait LampApi {
    fn switch(on: bool) -> bool;
    fn dim(percent: u8);
    #[query]
    fn is_on() -> bool;
    #[silo_only]
    fn flicker();
}

#[teatro::interface(
    name = "test.snapshot.ant",
    version = 1,
    key = (),
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
trait AntApi {
    fn march();
}

#[teatro::interface(
    name = "test.snapshot.pair",
    version = 1,
    key = (),
    placement = Anywhere,
    params = &[InterfaceId::of::<A>(), InterfaceId::of::<B>()],
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
trait PairApi<A: GrainInterface, B: GrainInterface> {
    fn pair();
}

fn line<'t>(text: &'t str, name: &str) -> &'t str {
    text.lines()
        .find(|line| line.ends_with(name))
        .unwrap_or("no such line")
}

#[test]
fn a_message_is_listed_with_how_it_reaches_its_grain() {
    let text = WireCatalog::new().interface::<LampApi>().render();

    assert!(text.starts_with("test.snapshot.lamp v3 "), "{text}");
    assert!(line(&text, "test.snapshot.lamp.switch").contains(" request "));
    assert!(line(&text, "test.snapshot.lamp.dim").contains(" one-way "));
    assert!(line(&text, "test.snapshot.lamp.is_on").contains(" query "));
    assert!(line(&text, "test.snapshot.lamp.flicker").contains(" on-silo "));
}

#[test]
fn the_text_does_not_depend_on_the_order_interfaces_are_listed_in() {
    let one = WireCatalog::new()
        .interface::<LampApi>()
        .interface::<AntApi>();
    let other = WireCatalog::new()
        .interface::<AntApi>()
        .interface::<LampApi>();

    assert_eq!(one.render(), other.render());
    assert!(one.render().starts_with("test.snapshot.ant "));
}

#[test]
fn messages_are_sorted_by_name() {
    let text = WireCatalog::new().interface::<LampApi>().render();
    let names: Vec<&str> = text
        .lines()
        .skip(1)
        .filter_map(|line| line.split_whitespace().last())
        .collect();

    assert_eq!(
        names,
        [
            "test.snapshot.lamp.dim",
            "test.snapshot.lamp.flicker",
            "test.snapshot.lamp.is_on",
            "test.snapshot.lamp.switch",
        ]
    );
}

#[test]
fn an_interface_is_named_after_the_interfaces_it_is_generic_over() {
    let text = WireCatalog::new()
        .interface::<PairApi<LampApi, AntApi>>()
        .render();

    assert!(
        text.starts_with("test.snapshot.pair<test.snapshot.lamp,test.snapshot.ant> v1 "),
        "{text}"
    );
}

#[test]
fn generic_interfaces_over_different_interfaces_have_different_fingerprints() {
    let lamp = WireCatalog::new()
        .interface::<PairApi<LampApi, AntApi>>()
        .render();
    let ant = WireCatalog::new()
        .interface::<PairApi<AntApi, LampApi>>()
        .render();

    assert_ne!(lamp.lines().next(), ant.lines().next());
}

#[test]
fn fingerprints_are_sixteen_hex_digits() {
    let text = WireCatalog::new().interface::<AntApi>().render();
    let hashes: Vec<&str> = text
        .lines()
        .map(|line| {
            line.split_whitespace()
                .find(|word| word.len() == 16)
                .unwrap()
        })
        .collect();

    assert_eq!(hashes.len(), 2);
    assert!(
        hashes
            .iter()
            .all(|hash| hash.chars().all(|digit| digit.is_ascii_hexdigit()))
    );
}

fn postcard() -> CodecCheck<Postcard> {
    CodecCheck::builder().codec(Postcard).build()
}

#[test]
fn samples_are_listed_in_hex_in_the_order_given() {
    let text = Encodings::new(postcard())
        .sample("a flag", &true)
        .sample("a pair", &(1_u8, 300_u16))
        .sample("nothing", &())
        .render();

    assert_eq!(text, "a flag: 01\na pair: 01ac02\nnothing: (empty)\n");
}

#[test]
fn a_sample_that_does_not_fit_the_frame_limit_says_so() {
    let text = Encodings::new(CodecCheck::builder().codec(Postcard).frame_limit(2).build())
        .sample("long", &[0_u8; 8])
        .render();

    assert!(
        text.starts_with(
            "long: the sample `long` cannot be encoded within the frame limit of 2 bytes"
        ),
        "{text}"
    );
}
