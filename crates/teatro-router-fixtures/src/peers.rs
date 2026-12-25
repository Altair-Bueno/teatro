//! Peers known by a client certificate their transport verified, what a
//! border knows about them, and rules over that.

use core::time::Duration;

use rcgen::CertificateParams;
use rcgen::KeyPair;
use rcgen::SanType;
use rcgen::date_time_ymd;
use teatro::GrainId;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Vouched;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::Grant;
use teatro_router::authorize::KeyRule;
use teatro_router::authorize::ReplaceAttributes;
use teatro_router::authorize::Rule;
use teatro_router::authorize::RulePolicy;
use teatro_router::authorize::RulePolicyConfig;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::reauthenticate;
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
use crate::silo::encoded;
use crate::silo::start_knowing;

/// Device 7, at the lab.
pub const SEVEN: &str = "spiffe://plant.test/device/7";
/// Device 8, at no site.
pub const EIGHT: &str = "spiffe://plant.test/device/8";
/// A peer the border's operator lists nowhere.
pub const STRANGER: &str = "spiffe://plant.test/stranger";

/// What the border knows as it starts.
pub fn known() -> AttributeTable<Plant> {
    AttributeTable::new()
        .attribute(SEVEN, "role", "device")
        .attribute(SEVEN, "device", encoded(&7_u32))
        .attribute(SEVEN, "site", "lab")
        .attribute(EIGHT, "role", "device")
        .attribute(EIGHT, "device", encoded(&8_u32))
}

pub fn having(attributes: &[(&str, &str)]) -> Attributes {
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
pub fn rules() -> Vec<Rule> {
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

/// A border that knows peers as `authenticate` hosts, with `attributes` about
/// them and `rules` over those.
pub fn border_knowing(
    router: RouterConfig,
    rules: Vec<Rule>,
    attributes: impl FnOnce(&mut Boot<Edge>) -> Host<AttributesApi<Plant>, Edge>,
    authenticate: impl FnOnce(&mut Boot<Edge>) -> Host<AuthenticateApi<Plant>, Edge>,
) -> Started {
    let policy = RulePolicy::new(RulePolicyConfig::builder().rules(rules).build());
    start_knowing(router, attributes, |boot| {
        (
            authenticate(boot),
            shared::pin_all(boot, HostConfig::default(), policy),
        )
    })
}

/// [`border_knowing`] what [`known`] lists, with [`rules`].
pub fn border(
    router: RouterConfig,
    authenticate: impl FnOnce(&mut Boot<Edge>) -> Host<AuthenticateApi<Plant>, Edge>,
) -> Started {
    let attributes = |boot: &mut _| shared::pin_all(boot, HostConfig::default(), known());
    border_knowing(router, rules(), attributes, authenticate)
}

/// Have the border know `table` instead, as its operator's code does.
pub async fn replace(border: &Started, table: AttributeTable<Plant>) {
    let to = GrainId::<AttributesApi<Plant>>::new(());
    let client = &Client::new(&border.silo);
    let sent = client.request(&to, ReplaceAttributes { table }).await;
    let replaced = sent.ok().unwrap();
    assert_eq!(replaced.reply().await, Ok(()));
}

/// Have the border know `table` instead, and the sessions of `identity` go by
/// it.
pub async fn change(border: &Started, table: AttributeTable<Plant>, identity: &str) {
    replace(border, table).await;
    let who = Reauthenticate::Peer(Identity(identity.as_bytes().to_vec()));
    let told = reauthenticate::<Plant, _>(&border.silo, &border.silo.router, who).await;
    assert_eq!(told, Ok(()));
}

pub fn uri(uri: &str) -> SanType {
    SanType::URI(uri.try_into().unwrap())
}

/// What a certificate for `names` says, good until `left` after the border
/// started.
pub fn params(names: Vec<SanType>, left: Duration) -> CertificateParams {
    let mut params = CertificateParams::default();
    params.subject_alt_names = names;
    params.not_after = date_time_ymd(1970, 1, 1) + EPOCH + left;
    params
}

pub fn signed(params: &CertificateParams) -> Vec<u8> {
    let key = KeyPair::generate().unwrap();
    params.self_signed(&key).unwrap().der().to_vec()
}

/// A certificate for the peer `identity`, good for an hour.
pub fn certificate(identity: &str) -> Vec<u8> {
    signed(&params(vec![uri(identity)], Duration::from_hours(1)))
}

/// `chain`, as a transport that verified it hands it over.
pub fn verified(chain: Vec<u8>) -> Credentials {
    Credentials {
        scheme: Scheme::CERTIFICATE,
        presented: chain,
        vouched: Vouched::Transport,
        replay_protected: true,
    }
}
