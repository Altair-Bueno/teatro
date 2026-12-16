//! What a subscriber learns from the spans and events of the conformance
//! suite's silos: how messages flow between grains, and what got lost.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::fmt;
use core::future::Future;
use std::collections::HashMap;
use std::sync::mpsc::Sender;
use std::sync::mpsc::channel;

use teatro_silo::conformance as kit;
use teatro_silo::conformance::Harness as _;
use teatro_tokio::TokioLocal;
use tokio::runtime::Builder;
use tracing::Event;
use tracing::Level;
use tracing::Subscriber;
use tracing::field::Field;
use tracing::field::Visit;
use tracing::span::Attributes;
use tracing::span::Id;
use tracing::span::Record;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt as _;

struct Harness;

impl kit::Harness for Harness {
    type Binding = TokioLocal;

    fn entropy() -> u64 {
        teatro_tokio::entropy()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(TokioLocal) -> T,
        T: Future<Output = ()> + 'static,
    {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let binding = TokioLocal::new(runtime.handle().clone());
        let driver = binding.clone();
        runtime.block_on(driver.run_until(test(binding)));
    }
}

type Named = HashMap<&'static str, String>;

#[derive(Debug, Default)]
struct Fields(Named);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

/// Something a subscriber was told.
enum Seen {
    Opened(u64, &'static str, Option<u64>, Named),
    Recorded(u64, Named),
    Followed(u64, u64),
    Closed(u64),
    Told(Level, Named),
}

/// Sends everything it sees to the test.
struct Recorder(Sender<Seen>);

impl Recorder {
    fn tell(&self, seen: Seen) {
        let _test_over = self.0.send(seen);
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Recorder {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, cx: Context<'_, S>) {
        let mut fields = Fields::default();
        attributes.record(&mut fields);
        let span = cx.span(id).unwrap();
        let parent = span.parent().map(|parent| parent.id().into_u64());
        self.tell(Seen::Opened(id.into_u64(), span.name(), parent, fields.0));
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        self.tell(Seen::Recorded(id.into_u64(), fields.0));
    }

    fn on_follows_from(&self, id: &Id, follows: &Id, _: Context<'_, S>) {
        self.tell(Seen::Followed(id.into_u64(), follows.into_u64()));
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.tell(Seen::Told(*event.metadata().level(), fields.0));
    }

    fn on_close(&self, id: Id, _: Context<'_, S>) {
        self.tell(Seen::Closed(id.into_u64()));
    }
}

#[derive(Debug)]
struct Span {
    name: &'static str,
    parent: Option<usize>,
    follows: Option<usize>,
    closed: bool,
    fields: Named,
}

impl Span {
    fn get(&self, field: &str) -> Option<&str> {
        self.fields.get(field).map(String::as_str)
    }

    fn is(&self, name: &str, request: &str) -> bool {
        self.name == name && self.get("request") == Some(request)
    }
}

#[derive(Debug, Default)]
struct Trace {
    spans: Vec<Span>,
    events: Vec<(Level, Named)>,
}

impl Trace {
    /// Everything `scenario` told subscribers.
    fn of<F: Future<Output = ()> + 'static>(scenario: impl FnOnce(TokioLocal) -> F) -> Self {
        let (recorder, seen) = channel();
        {
            let _recording = tracing_subscriber::registry()
                .with(Recorder(recorder))
                .set_default();
            Harness::run(scenario);
        }
        let mut trace = Self::default();
        let mut latest = HashMap::new();
        for seen in seen.try_iter() {
            match seen {
                Seen::Opened(id, name, parent, fields) => {
                    let parent = parent.map(|parent| latest[&parent]);
                    latest.insert(id, trace.spans.len());
                    trace.spans.push(Span {
                        name,
                        parent,
                        follows: None,
                        closed: false,
                        fields,
                    });
                }
                Seen::Recorded(id, fields) => trace.spans[latest[&id]].fields.extend(fields),
                Seen::Followed(id, follows) => {
                    trace.spans[latest[&id]].follows = Some(latest[&follows]);
                }
                Seen::Closed(id) => trace.spans[latest[&id]].closed = true,
                Seen::Told(level, fields) => trace.events.push((level, fields)),
            }
        }
        trace
    }

    fn find(&self, name: &str, request: &str) -> &Span {
        let found = self.spans.iter().find(|span| span.is(name, request));
        assert!(found.is_some(), "no {name} of {request} in {self:#?}");
        found.unwrap()
    }

    /// The turns handling the message `sent` identifies.
    fn turns_of(&self, sent: &Span) -> Vec<&Span> {
        let msg = sent.get("msg");
        assert!(msg.is_some(), "{sent:?} is not identified");
        self.spans
            .iter()
            .filter(|span| span.name == "turn" && span.get("msg") == msg)
            .collect()
    }

    fn told(&self, level: Level, message: &str) -> bool {
        self.events.iter().any(|(at, fields)| {
            *at == level
                && fields
                    .get("message")
                    .is_some_and(|told| told.contains(message))
        })
    }

    /// Whether going back from `from` through parents, links and shared
    /// message identities reaches a span `to` accepts.
    fn leads_back(&self, from: &Span, to: impl Fn(&Span) -> bool) -> bool {
        let sender = |span: &Span| {
            let msg = span.get("msg").filter(|_| span.name == "turn")?;
            self.spans
                .iter()
                .find(|sent| sent.name != "turn" && sent.get("msg") == Some(msg))
        };
        let mut at = Some(from);
        for _ in 0..=self.spans.len() {
            let Some(span) = at else { return false };
            if to(span) {
                return true;
            }
            at = span
                .parent
                .or(span.follows)
                .map(|cause| &self.spans[cause])
                .or_else(|| sender(span));
        }
        false
    }
}

#[test]
fn awaited_calls_hold_the_turns_they_cause() {
    let trace = Trace::of(kit::virtual_grains_start_from_default_and_keep_writes);
    let turn = trace.find("turn", "kit.counter.add");
    let call = &trace.spans[turn.parent.unwrap()];
    assert!(call.is("call", "kit.counter.add"), "{call:?}");
    assert_eq!(call.get("to"), Some("kit.counter"));
    assert_eq!(call.get("key"), turn.get("key"));
    assert_eq!(call.get("outcome"), Some("ok"));
    assert_eq!(turn.get("outcome"), Some("ok"));
    assert!(call.closed && turn.closed);
}

#[test]
fn turns_hold_the_saves_they_wait_for() {
    let trace = Trace::of(kit::virtual_grains_start_from_default_and_keep_writes);
    assert!(trace.spans.iter().any(|span| {
        span.is("store", "teatro.store.save")
            && span.get("grain") == Some("kit.counter")
            && trace.leads_back(span, |span| span.is("turn", "kit.counter.add"))
    }));
}

#[test]
fn one_way_messages_link_turns_without_holding_them() {
    let trace = Trace::of(kit::one_way_messages_arrive);
    let poked = trace.find("turn", "kit.counter.add");
    assert_eq!(poked.parent, None);
    let send = &trace.spans[poked.follows.unwrap()];
    assert!(send.is("send", "kit.counter.add"), "{send:?}");
    assert!(trace.leads_back(poked, |span| span.is("turn", "kit.counter.poke")));
}

#[test]
fn turns_name_the_call_that_crossed_to_their_silo() {
    let trace = Trace::of(kit::calls_reach_grains_on_other_silos::<Harness>);
    let call = trace.find("call", "kit.counter.add");
    let turns = trace.turns_of(call);
    assert_eq!(turns.len(), 1, "{turns:?}");
    assert_eq!(turns[0].get("grain"), Some("kit.counter"));
    assert_eq!(turns[0].get("from"), Some("1"));
    assert_eq!(turns[0].parent, None);
    assert_eq!(call.get("outcome"), Some("ok"));
}

#[test]
fn turns_name_the_one_way_message_that_crossed_to_their_silo() {
    let trace = Trace::of(kit::one_way_messages_reach_other_silos::<Harness>);
    let send = trace.find("send", "kit.counter.add");
    assert_eq!(trace.turns_of(send).len(), 1);
}

#[test]
fn outcomes_lead_back_to_their_call_on_one_silo() {
    let trace = Trace::of(kit::outcomes_arrive_as_messages);
    let reported = trace.find("turn", "kit.counter.reported");
    assert!(trace.leads_back(reported, |span| span.is("turn", "kit.counter.survey")));
}

#[test]
fn outcomes_keep_the_identity_of_their_call_across_silos() {
    let trace = Trace::of(kit::outcomes_cross_silos::<Harness>);
    let turns = trace.turns_of(trace.find("send", "kit.counter.get"));
    assert_eq!(turns.len(), 2, "the call's and its outcome's: {turns:?}");
}

#[test]
fn topic_items_lead_back_to_their_publisher_across_silos() {
    let trace = Trace::of(kit::subscribers_hear_items_from_other_silos::<Harness>);
    let heard = trace.find("turn", "kit.counter.heard");
    let published = |span: &Span| span.name == "turn" && span.get("grain") == Some("kit.ticks");
    assert!(trace.leads_back(heard, published), "{trace:#?}");
}

#[test]
fn renewed_advertisements_open_no_turn() {
    let trace = Trace::of(kit::calls_reach_grains_on_other_silos::<Harness>);
    let renewed: Vec<_> = trace
        .spans
        .iter()
        .filter(|span| span.get("grain") == Some("teatro.directory"))
        .filter(|span| span.get("request") == Some("teatro.directory.advertise"))
        .collect();
    assert!(renewed.is_empty(), "{renewed:?}");
}

#[test]
fn activations_name_the_turn_they_start_with() {
    let trace = Trace::of(kit::virtual_grains_start_from_default_and_keep_writes);
    let first = trace.find("turn", "teatro.activated");
    assert_eq!(first.get("grain"), Some("kit.counter"));
}

#[test]
fn the_engines_own_messages_open_no_turn() {
    let trace = Trace::of(kit::calls_reach_grains_on_other_silos::<Harness>);
    let engine = [
        "teatro.activator",
        "teatro.spawn",
        "teatro.calls",
        "teatro.ingress",
        "teatro.link",
    ];
    let opened: Vec<_> = trace
        .spans
        .iter()
        .filter(|span| span.name == "turn")
        .filter(|span| engine.contains(&span.get("grain").unwrap()))
        .collect();
    assert!(opened.is_empty(), "{opened:?}");
}

#[test]
fn failed_turns_are_told() {
    let trace = Trace::of(kit::failed_write_turns_are_saved_without_a_reply);
    let turn = trace.find("turn", "kit.counter.fail");
    assert_eq!(turn.get("outcome"), Some("failed"));
    let call = &trace.spans[turn.parent.unwrap()];
    assert_eq!(call.get("outcome"), Some("no reply"));
    assert!(trace.told(Level::WARN, "turn failed"));
}

#[test]
fn what_gets_lost_is_told() {
    let unreadable = Trace::of(kit::unreadable_grains_are_never_activated);
    assert!(unreadable.told(Level::ERROR, "grain could not be loaded"));
    let conflicting = Trace::of(kit::conflicting_saves_discard_the_turn);
    assert!(conflicting.told(Level::ERROR, "grain could not be saved"));
    let expired = Trace::of(kit::expired_requests_are_never_handled);
    assert!(expired.told(Level::WARN, "message expired"));
    let unhosted = Trace::of(kit::unhosted_interfaces_hand_messages_back);
    assert!(unhosted.told(Level::WARN, "message undelivered"));
    let forwarded = Trace::of(kit::frames_forwarded_too_often_are_reported::<Harness>);
    assert!(forwarded.told(Level::WARN, "frame lost"));
    let lapsed = Trace::of(kit::silos_whose_lease_lapsed_fence_at_once::<Harness>);
    assert!(lapsed.told(Level::WARN, "silo fenced"));
}
