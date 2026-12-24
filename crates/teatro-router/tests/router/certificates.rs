//! Peers known by a client certificate their transport verified, and rules
//! over their attributes deciding what each may do.

use core::future::Future;
use core::time::Duration;

use rcgen::CertificateParams;
use rcgen::CustomExtension;
use rcgen::KeyPair;
use rcgen::SanType;
use rcgen::date_time_ymd;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message as _;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::system::Kind;
use teatro_router::Answer;
use teatro_router::AttributeTable;
use teatro_router::Attributes;
use teatro_router::AttributesApi;
use teatro_router::CertificateAuthenticator;
use teatro_router::CertificateAuthenticatorConfig;
use teatro_router::Credentials;
use teatro_router::FindAttributes;
use teatro_router::FrontName;
use teatro_router::Grant;
use teatro_router::Identity;
use teatro_router::KeyRule;
use teatro_router::Reauthenticate;
use teatro_router::Refusal;
use teatro_router::Refused;
use teatro_router::ReplaceAttributes;
use teatro_router::RouterConfig;
use teatro_router::Rule;
use teatro_router::RulePolicy;
use teatro_router::RulePolicyConfig;
use teatro_router::Scheme;
use teatro_router::Subject;
use teatro_router::Vouched;
use teatro_router::reauthenticate;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::shared;

use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::EPOCH;
use crate::silo::Edge;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::Started;
use crate::silo::call;
use crate::silo::encoded;
use crate::silo::frame;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start_knowing;

/// Device 7, at the lab.
pub(crate) const SEVEN: &str = "spiffe://plant.test/device/7";
/// Device 8, at no site.
pub(crate) const EIGHT: &str = "spiffe://plant.test/device/8";
/// A peer the border's operator lists nowhere.
pub(crate) const STRANGER: &str = "spiffe://plant.test/stranger";

/// The object identifier of the subject alternative names.
const ALTERNATIVE_NAMES: &[u64] = &[2, 5, 29, 17];

/// What the border knows as it starts.
pub(crate) fn known() -> AttributeTable<Plant> {
    AttributeTable::new()
        .attribute(SEVEN, "role", "device")
        .attribute(SEVEN, "device", encoded(&7_u32))
        .attribute(SEVEN, "site", "lab")
        .attribute(EIGHT, "role", "device")
        .attribute(EIGHT, "device", encoded(&8_u32))
}

fn having(attributes: &[(&str, &str)]) -> Attributes {
    let bytes = |text: &str| text.as_bytes().to_vec();
    Attributes(
        attributes
            .iter()
            .map(|(name, value)| (bytes(name), bytes(value)))
            .collect(),
    )
}

/// Devices add to their own counter, hold and read it; those at the lab read
/// every counter.
fn rules() -> Vec<Rule> {
    let own = || KeyRule::EqualsAttribute(b"device".to_vec());
    vec![
        Rule {
            attributes: having(&[("role", "device")]),
            grants: vec![
                Grant::call::<CounterApi, Add>(own()),
                Grant::send::<CounterApi, Add>(own()),
                Grant::call::<CounterApi, Get>(own()),
                Grant::call::<CounterApi, Hold>(own()),
            ],
        },
        Rule {
            attributes: having(&[("role", "device"), ("site", "lab")]),
            grants: vec![Grant::call::<CounterApi, Get>(KeyRule::Any)],
        },
    ]
}

fn border_with(router: RouterConfig, rules: Vec<Rule>) -> Started {
    border_knowing(router, rules, |boot| {
        shared::pin_all(boot, HostConfig::default(), known())
    })
}

fn border_knowing(
    router: RouterConfig,
    rules: Vec<Rule>,
    attributes: impl FnOnce(&mut Boot<Edge>) -> Host<AttributesApi<Plant>, Edge>,
) -> Started {
    let policy = RulePolicy::new(RulePolicyConfig::builder().rules(rules).build());
    start_knowing(router, attributes, |boot| {
        (
            shared::pin_all(
                boot,
                HostConfig::default(),
                CertificateAuthenticator::default(),
            ),
            shared::pin_all(boot, HostConfig::default(), policy),
        )
    })
}

/// Have the border know `table` instead, as its operator's code does.
pub(crate) async fn replace(border: &Started, table: AttributeTable<Plant>) {
    let to = GrainId::<AttributesApi<Plant>>::new(());
    let sent = Client::new(border.silo).request(&to, ReplaceAttributes { table });
    let replaced = sent.await.ok().unwrap();
    assert_eq!(replaced.reply().await, Ok(()));
}

/// Have the border know `table` instead, and the sessions of `identity` go by
/// it.
pub(crate) async fn change(border: &Started, table: AttributeTable<Plant>, identity: &str) {
    replace(border, table).await;
    let who = Reauthenticate::Peer(Identity(identity.as_bytes().to_vec()));
    let told = reauthenticate::<Plant, _>(border.silo, &border.silo.router, who).await;
    assert_eq!(told, Ok(()));
}

pub(crate) fn border(router: RouterConfig) -> Started {
    border_with(router, rules())
}

fn uri(uri: &str) -> SanType {
    SanType::URI(uri.try_into().unwrap())
}

/// What a certificate for `names` says, good until `left` after the border
/// started.
fn params(names: Vec<SanType>, left: Duration) -> CertificateParams {
    let mut params = CertificateParams::default();
    params.subject_alt_names = names;
    params.not_after = date_time_ymd(1970, 1, 1) + EPOCH + left;
    params
}

fn signed(params: &CertificateParams) -> Vec<u8> {
    let key = KeyPair::generate().unwrap();
    params.self_signed(&key).unwrap().der().to_vec()
}

/// A certificate for the peer `identity`, good for an hour.
pub(crate) fn certificate(identity: &str) -> Vec<u8> {
    signed(&params(vec![uri(identity)], Duration::from_hours(1)))
}

/// `chain`, as a transport that verified it hands it over.
pub(crate) fn verified(chain: Vec<u8>) -> Credentials {
    Credentials {
        scheme: Scheme::CERTIFICATE,
        presented: chain,
        vouched: Vouched::Transport,
        replay_protected: true,
    }
}

fn refused(refusal: Refusal) -> Answer {
    Answer::Refused(refusal)
}

/// Submit a call of `get` to counter `key` on session `session`.
async fn get(
    border: &Started,
    session: &str,
    credentials: Option<Credentials>,
    key: u32,
) -> Option<Answer> {
    recv(border.post_as(session, credentials, call(key, &Get)).await).await
}

#[tokio::test(start_paused = true)]
async fn credentials_the_transport_did_not_verify_are_refused() {
    let mut border = border(RouterConfig::default());
    let chain = certificate(SEVEN);
    let unverified = Credentials {
        vouched: Vouched::Nobody,
        ..verified(chain.clone())
    };
    let bearer = Credentials {
        scheme: Scheme::BEARER,
        ..verified(chain.clone())
    };
    for (session, credentials) in [
        ("unverified", unverified),
        ("scheme", bearer),
        ("token", Credentials::bearer(b"alice".to_vec())),
    ] {
        assert_eq!(
            get(&border, session, Some(credentials), 7).await,
            Some(refused(Refusal::Unauthenticated)),
            "{session}"
        );
    }
    assert_eq!(border.seen(), []);
    assert_eq!(
        get(&border, "verified", Some(verified(chain)), 7).await,
        Some(replied(&0_u32))
    );
}

#[tokio::test(start_paused = true)]
async fn a_device_reaches_its_own_key_and_no_other() {
    let mut border = border(RouterConfig::default());
    let eight = Some(verified(certificate(EIGHT)));
    let add = |key| call(key, &Add { n: 2 });
    let own = border.post_as("8", eight, add(8)).await;
    assert_eq!(recv(own).await, Some(replied(&2_u32)));
    let sent = border
        .submit("8", None, frame(8, Kind::Send, &Add { n: 3 }))
        .await;
    assert_eq!(sent, Some(Answer::Taken));
    assert_eq!(get(&border, "8", None, 8).await, Some(replied(&5_u32)));

    assert_eq!(
        border.submit("8", None, add(7)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(
        get(&border, "8", None, 7).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(
        border.seen(),
        [(8, Add::NAME), (8, Add::NAME), (8, Get::NAME)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_subject_gets_what_all_the_rules_that_hold_for_it_grant() {
    let border = border(RouterConfig::default());
    let seven = Some(verified(certificate(SEVEN)));
    assert_eq!(
        get(&border, "7", seven, 8).await,
        Some(replied(&0_u32)),
        "the rule for the lab did not hold"
    );
    assert_eq!(
        border.submit("7", None, call(7, &Add { n: 1 })).await,
        Some(replied(&1_u32)),
        "the rule for devices did not hold"
    );
    assert_eq!(
        border.submit("7", None, call(8, &Add { n: 1 })).await,
        Some(refused(Refusal::Denied))
    );
}

#[tokio::test(start_paused = true)]
async fn a_peer_no_rule_matches_is_denied() {
    let mut border = border(RouterConfig::default());
    let stranger = Some(verified(certificate(STRANGER)));
    assert_eq!(
        get(&border, "s", stranger, 7).await,
        Some(refused(Refusal::Denied)),
        "it is authenticated, but nothing is granted to it"
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_rule_without_conditions_holds_for_every_authenticated_peer() {
    let everyone = Rule {
        attributes: Attributes::default(),
        grants: vec![Grant::call::<CounterApi, Get>(KeyRule::Any)],
    };
    let border = border_with(RouterConfig::default(), vec![everyone]);
    let stranger = verified(certificate(STRANGER));
    let unverified = Credentials {
        vouched: Vouched::Nobody,
        ..stranger.clone()
    };
    assert_eq!(
        get(&border, "s", Some(stranger), 7).await,
        Some(replied(&0_u32))
    );
    assert_eq!(
        border.submit("s", None, call(7, &Add { n: 1 })).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(
        get(&border, "u", Some(unverified), 7).await,
        Some(refused(Refusal::Unauthenticated))
    );
}

#[tokio::test(start_paused = true)]
async fn an_identity_longer_than_the_border_takes_is_refused() {
    let limit = SEVEN.len();
    let border = border(RouterConfig::builder().max_identity_len(limit).build());
    let long = Some(verified(certificate(&format!("{SEVEN}0"))));
    assert_eq!(
        get(&border, "long", long, 7).await,
        Some(refused(Refusal::Unauthenticated))
    );
    let seven = Some(verified(certificate(SEVEN)));
    assert_eq!(get(&border, "7", seven, 7).await, Some(replied(&0_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_session_whose_certificate_expired_closes_after_the_grace() {
    let mut border = border(
        RouterConfig::builder()
            .refresh_grace(Duration::from_secs(5))
            .build(),
    );
    let short = || {
        let short = params(vec![uri(SEVEN)], Duration::from_secs(10));
        verified(signed(&short))
    };
    for session in ["left", "refreshed"] {
        assert_eq!(
            get(&border, session, Some(short()), 7).await,
            Some(replied(&0_u32))
        );
    }
    tokio::time::advance(Duration::from_secs(12)).await;
    assert_eq!(
        get(&border, "left", None, 7).await,
        Some(replied(&0_u32)),
        "the grace was not kept"
    );
    let renewed = border
        .post_refresh_as("refreshed", verified(certificate(SEVEN)))
        .await;
    assert_eq!(recv(renewed).await, Some(Answer::Taken));

    tokio::time::advance(Duration::from_secs(4)).await;
    border.seen();
    assert_eq!(
        get(&border, "left", None, 7).await,
        Some(refused(Refusal::Closed))
    );
    assert_eq!(border.seen(), []);
    assert_eq!(
        get(&border, "refreshed", None, 7).await,
        Some(replied(&0_u32))
    );
    assert_eq!(
        get(&border, "new", Some(short()), 7).await,
        Some(refused(Refusal::Unauthenticated)),
        "an expired certificate opened a session"
    );
}

/// The extension of the subject alternative names, holding `names` in DER.
fn alternative_names(names: &[u8]) -> CustomExtension {
    let length = u8::try_from(names.len()).unwrap();
    let mut content = vec![0x30, length];
    content.extend(names);
    CustomExtension::from_oid_content(ALTERNATIVE_NAMES, content)
}

#[tokio::test(start_paused = true)]
async fn malformed_chains_are_refused_and_the_next_peer_is_served() {
    let mut border = border(RouterConfig::default());
    let good = certificate(SEVEN);
    let hour = Duration::from_hours(1);
    let trailing = |more: &[u8]| [good.as_slice(), more].concat();
    let twice = {
        let mut twice = params(vec![uri(SEVEN)], hour);
        twice.custom_extensions = vec![alternative_names(&[])];
        signed(&twice)
    };
    let not_text = {
        let mut not_text = params(Vec::new(), hour);
        // One URI of one byte, and one that is not UTF-8.
        let names = [0x86, 1, b'a', 0x86, 1, 0xff];
        not_text.custom_extensions = vec![alternative_names(&names)];
        signed(&not_text)
    };
    let dns = || SanType::DnsName("plant.test".try_into().unwrap());
    let cases = [
        ("empty", Vec::new()),
        ("garbage", b"\xff\xfe not a certificate".to_vec()),
        ("truncated", good[..good.len() / 2].to_vec()),
        ("one byte short", good[..good.len() - 1].to_vec()),
        (
            "an endless length",
            vec![0x30, 0x88, 255, 255, 255, 255, 255, 255, 255, 255],
        ),
        ("trailing garbage", trailing(b"\xff\xfe")),
        ("a truncated issuer", trailing(&good[..good.len() / 2])),
        ("no names", signed(&params(Vec::new(), hour))),
        ("no URI", signed(&params(vec![dns()], hour))),
        (
            "two URIs",
            signed(&params(vec![uri(SEVEN), uri(EIGHT)], hour)),
        ),
        ("names given twice", twice),
        ("a URI that is no text", not_text),
    ];
    for (what, chain) in cases {
        assert_eq!(
            get(&border, what, Some(verified(chain)), 7).await,
            Some(refused(Refusal::Unauthenticated)),
            "{what}"
        );
        assert_eq!(border.seen(), [], "{what}");
        assert_eq!(
            get(&border, "7", Some(verified(good.clone())), 7).await,
            Some(replied(&0_u32)),
            "the peer after {what}"
        );
        border.seen();
        border.close("7").await;
    }
}

fn front(name: &str) -> Vouched {
    Vouched::Front(FrontName(name.as_bytes().to_vec()))
}

/// An authenticator that trusts the proxy `edge-proxy` beside the transport.
fn behind_a_proxy() -> CertificateAuthenticator<Plant> {
    let config = CertificateAuthenticatorConfig::builder().fronts(["edge-proxy"]);
    CertificateAuthenticator::new(config.build())
}

#[test]
fn a_certificate_is_taken_from_the_transport_and_from_the_listed_fronts() {
    let plain = CertificateAuthenticator::<Plant>::default();
    let proxied = behind_a_proxy();
    let chain = certificate(SEVEN);
    let taken = |plug: &CertificateAuthenticator<Plant>, vouched| {
        let credentials = Credentials {
            vouched,
            ..verified(chain.clone())
        };
        plug.subject(&credentials, EPOCH).map(|_| ())
    };
    assert_eq!(taken(&plain, Vouched::Transport), Ok(()));
    assert_eq!(taken(&plain, front("edge-proxy")), Err(Refused));
    assert_eq!(taken(&proxied, Vouched::Transport), Ok(()));
    assert_eq!(taken(&proxied, front("edge-proxy")), Ok(()));
    assert_eq!(taken(&proxied, front("other-proxy")), Err(Refused));
    assert_eq!(taken(&proxied, Vouched::Nobody), Err(Refused));
}

#[tokio::test(start_paused = true)]
async fn the_hosted_authenticator_trusts_the_fronts_it_was_configured_with() {
    let policy = RulePolicy::new(RulePolicyConfig::builder().rules(rules()).build());
    let mut border = start_knowing(
        RouterConfig::default(),
        |boot| shared::pin_all(boot, HostConfig::default(), known()),
        |boot| {
            (
                shared::pin_all(boot, HostConfig::default(), behind_a_proxy()),
                shared::pin_all(boot, HostConfig::default(), policy),
            )
        },
    );
    let by = |name| Credentials {
        vouched: front(name),
        ..verified(certificate(SEVEN))
    };
    assert_eq!(
        get(&border, "o", Some(by("other-proxy")), 7).await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(border.seen(), []);
    assert_eq!(
        get(&border, "e", Some(by("edge-proxy")), 7).await,
        Some(replied(&0_u32))
    );
}

/// The subject of `chain` when the border starts.
fn subject(chain: Vec<u8>) -> Result<Subject, Refused> {
    CertificateAuthenticator::<Plant>::default().subject(&verified(chain), EPOCH)
}

#[test]
fn only_the_first_certificate_of_a_chain_names_the_peer() {
    let dns = SanType::DnsName("plant.test".try_into().unwrap());
    let leaf = signed(&params(vec![dns, uri(SEVEN)], Duration::from_mins(1)));
    let chain = [leaf, certificate(EIGHT), certificate(STRANGER)].concat();
    let subject = subject(chain).unwrap();
    assert_eq!(subject.identity, Identity(SEVEN.as_bytes().to_vec()));
    assert_eq!(subject.attributes, Attributes::default());
    assert_eq!(subject.grants, None);
    assert_eq!(subject.renew_after, Some(Duration::from_mins(1)));
}

#[test]
fn dates_at_the_limits_are_read() {
    let until = |not_after| {
        let mut params = params(vec![uri(SEVEN)], Duration::ZERO);
        params.not_before = date_time_ymd(1, 1, 1);
        params.not_after = not_after;
        subject(signed(&params)).map(|subject| subject.renew_after)
    };
    // 9999-12-31 and 2049-12-31, before and after which the encoding of
    // dates changes, in seconds since the epoch.
    let left = |date| Ok(Some(Duration::from_secs(date).saturating_sub(EPOCH)));
    assert_eq!(until(date_time_ymd(9999, 12, 31)), left(253_402_214_400));
    assert_eq!(until(date_time_ymd(2049, 12, 31)), left(2_524_521_600));
    assert_eq!(until(date_time_ymd(1969, 12, 31)), Err(Refused));
    assert_eq!(until(date_time_ymd(1, 1, 1)), Err(Refused));
    let second = Duration::from_secs(1);
    let start = date_time_ymd(1970, 1, 1) + EPOCH;
    assert_eq!(until(start + second), Ok(Some(second)));
    assert_eq!(until(start), Err(Refused), "it expires right now");
}

#[test]
fn a_certificate_is_refused_until_the_clock_of_the_silo_finds_it_good() {
    let mut params = params(vec![uri(SEVEN)], Duration::from_hours(1));
    params.not_before = date_time_ymd(1970, 1, 1) + EPOCH;
    let issued = verified(signed(&params));
    let at = |now| {
        CertificateAuthenticator::<Plant>::default()
            .subject(&issued, now)
            .map(|_| ())
    };
    assert_eq!(at(EPOCH), Ok(()), "it is good right now");
    let second = Duration::from_secs(1);
    assert_eq!(at(EPOCH.saturating_sub(second)), Err(Refused));
    // The clock of a silo that counts from its start.
    for since_start in [Duration::ZERO, second, Duration::from_hours(10_000)] {
        assert_eq!(at(since_start), Err(Refused), "{since_start:?}");
    }
    // The guard has a limit, which the rustdoc of the authenticator names.
    params.not_before = date_time_ymd(1970, 1, 1);
    let always = verified(signed(&params));
    assert!(
        CertificateAuthenticator::<Plant>::default()
            .subject(&always, Duration::ZERO)
            .is_ok()
    );
}

/// A pinned grain that panics ends the process of its border.
#[test]
fn no_change_to_a_certificate_makes_the_authenticator_panic() {
    let good = certificate(SEVEN);
    for end in 0..good.len() {
        assert_eq!(subject(good[..end].to_vec()), Err(Refused), "{end} bytes");
    }
    for at in 0..good.len() {
        for byte in 0..=u8::MAX {
            let mut changed = good.clone();
            changed[at] = byte;
            let _accepted_or_refused = subject(changed);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_peer_revoked_in_the_table_is_cut_off_until_it_is_back() {
    let border = border(RouterConfig::default());
    let seven = verified(certificate(SEVEN));
    let eight = verified(certificate(EIGHT));
    let served = Some(replied(&0_u32));
    let cut_off = Some(refused(Refusal::Unauthenticated));
    assert_eq!(get(&border, "7", Some(seven.clone()), 7).await, served);
    assert_eq!(get(&border, "8", Some(eight), 8).await, served);
    change(&border, known().revoke(SEVEN), SEVEN).await;
    for session in ["7", "another"] {
        assert_eq!(
            get(&border, session, Some(seven.clone()), 7).await,
            cut_off,
            "{session}"
        );
    }
    assert_eq!(
        get(&border, "8", None, 8).await,
        served,
        "another peer was cut off"
    );
    change(&border, known(), SEVEN).await;
    assert_eq!(get(&border, "7", Some(seven), 7).await, served);
}

#[tokio::test(start_paused = true)]
async fn a_peer_loses_what_an_attribute_let_it_do() {
    let border = border(RouterConfig::default());
    let seven = || Some(verified(certificate(SEVEN)));
    let served = Some(replied(&0_u32));
    assert_eq!(get(&border, "7", seven(), 8).await, served);
    let moved_out = AttributeTable::new()
        .attribute(SEVEN, "role", "device")
        .attribute(SEVEN, "device", encoded(&7_u32));
    change(&border, moved_out, SEVEN).await;
    let denied = Some(refused(Refusal::Denied));
    assert_eq!(get(&border, "7", seven(), 8).await, denied);
    assert_eq!(get(&border, "7", None, 7).await, served);
    change(&border, AttributeTable::new(), SEVEN).await;
    assert_eq!(
        get(&border, "7", seven(), 7).await,
        denied,
        "a peer that is no longer listed is known, and may do nothing"
    );
}

/// The operator's code replaced the table, and told no session.
#[tokio::test(start_paused = true)]
async fn a_replaced_table_holds_for_every_session_once_the_period_passed() {
    let every = Duration::from_secs(20);
    let router = RouterConfig::builder()
        .reauthenticate_every(Some(every))
        .build();
    let border = border(router);
    let seven = || Some(verified(certificate(SEVEN)));
    let served = Some(replied(&0_u32));
    assert_eq!(get(&border, "7", seven(), 7).await, served);
    replace(&border, known().revoke(SEVEN)).await;
    tokio::time::advance(every).await;
    assert_eq!(
        get(&border, "7", seven(), 7).await,
        Some(refused(Refusal::Unauthenticated))
    );
}

/// A table that gives no answer, and lets its caller know at once.
#[derive(Debug, Dispatch)]
struct Silent;

impl Grain for Silent {
    type Interface = AttributesApi<Plant>;
    type Error = NoReply;
}

impl Pinned for Silent {}

impl<C: Send> Handle<ReplaceAttributes<Plant>, C> for Silent {
    fn handle(
        &mut self,
        _: ReplaceAttributes<Plant>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        core::future::ready(Err(NoReply))
    }
}

impl<C: Send> Query<FindAttributes, C> for Silent {
    fn query(
        &self,
        _: FindAttributes,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Attributes>, NoReply>> + Send {
        core::future::ready(Err(NoReply))
    }
}

/// Not even as a peer nothing is known about, whom a rule may let in.
#[tokio::test(start_paused = true)]
async fn nobody_gets_in_while_the_table_does_not_answer() {
    let everyone = Rule {
        attributes: Attributes::default(),
        grants: vec![Grant::call::<CounterApi, Get>(KeyRule::Any)],
    };
    let mut border = border_knowing(RouterConfig::default(), vec![everyone], |boot| {
        shared::pin_all(boot, HostConfig::default(), Silent)
    });
    assert_eq!(
        get(&border, "7", Some(verified(certificate(SEVEN))), 7).await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(border.seen(), []);
}

#[test]
fn a_revoked_peer_has_no_attributes_and_an_unknown_one_none_to_name() {
    let table = AttributeTable::<Plant>::new()
        .revoke(SEVEN)
        .attribute(SEVEN, "role", "device")
        .attribute(EIGHT, "role", "device");
    let of = |identity: &str| table.attributes(&Identity(identity.as_bytes().to_vec()));
    assert_eq!(of(SEVEN), None);
    assert_eq!(of(EIGHT), Some(having(&[("role", "device")])));
    assert_eq!(of(STRANGER), Some(Attributes::default()));
}
