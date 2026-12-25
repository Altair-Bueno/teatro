use alloc::string::String;
use core::num::NonZeroU32;
use core::num::NonZeroUsize;
use core::time::Duration;

use crate::binding::Capacity;

/// Settings of a whole silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct SiloConfig {
    /// How long a call may take, from when it is made until its caller
    /// hears an outcome: its wait for room in a full mailbox, its way to
    /// another silo and the wait for its reply all count, wherever the grain
    /// lives. A call that found no room by then is handed back undelivered,
    /// or refused; one that may have run resolves to
    /// [`CallError::NoReply`](teatro::CallError::NoReply). So a call that
    /// found room late has less time left for its reply.
    ///
    /// The sender of a one-way message, such as one sent with `call_into`,
    /// waits as long for room in a full mailbox before the message is handed
    /// back. For a grain on another
    /// silo it may wait as long again at each further step: until the
    /// message may leave, and until the link answers whether it took it.
    ///
    /// A message whose link has not answered in time is never sent again,
    /// but the link may still deliver it: a call gets no reply, and a
    /// one-way message is handed back, which then means "not confirmed". Its
    /// place among the requests on their way to that silo comes back once
    /// the link answers, and settles the frame if it took it.
    #[builder(default = Duration::from_secs(30))]
    pub response_timeout: Duration,
    /// How long the topic backend waits for room in the spawner's mailbox to
    /// hand it a task that delivers an item; `None` waits without limit.
    ///
    /// When it lapses, a topic's fanout gives the item up for the
    /// subscribers of that type, and [the silo
    /// hears](crate::Silo::undelivered) of it. The grain keeping
    /// those subscribers, which waits no longer than the fanout waits for
    /// its reply, but for the time the item took to reach another silo,
    /// refuses the item instead, and is offered it again as
    /// [`delivery_attempts`](Self::delivery_attempts) allows; once it handed
    /// the item to one task, that task delivers what the spawner has no room
    /// for itself.
    #[builder(required, default = Some(Duration::from_secs(30)))]
    pub spawn_timeout: Option<Duration>,
    /// How many activations of a virtual grain a request may be offered
    /// to: the one its activator named, and more if each ended before the
    /// request reached it. Activations ending every time mean the grain
    /// cannot be activated now, and the request is handed back undelivered.
    ///
    /// An activation found ended [`HostConfig::idle`] or longer after the
    /// activator prepared it may have idled out, as those of a healthy grain
    /// do, and does not count: the request is offered on until its deadline,
    /// or for [`response_timeout`](Self::response_timeout) if that is
    /// shorter. So a grain that cannot be activated is refused after this
    /// many only while its activations fail sooner than `idle`; a very
    /// short `idle` leaves the end to the deadline.
    #[builder(default = NonZeroU32::MIN.saturating_add(1))]
    pub resolve_attempts: NonZeroU32,
    /// How many times the cluster's topic backend tries to hand an item to
    /// a subscriber, or to the grain keeping the subscribers of a type,
    /// before it gives the item up for them; [`Capacity::Unbounded`] tries
    /// until they take it.
    ///
    /// The [silo](crate::Silo::undelivered) hears once
    /// of each grain that missed an item: lost for
    /// [`Loss::Lost`](teatro::system::Loss::Lost) when an attempt may have
    /// delivered it, and for what stopped the last attempt otherwise. That
    /// includes an item the grain keeping the subscribers refused because
    /// the spawner took no task: no subscriber heard it, but its silo cannot
    /// tell the one offering it so.
    ///
    /// More than one attempt may deliver an item twice, when its subscriber
    /// took it but the reply did not arrive in time.
    ///
    /// Every item takes all these attempts for a type of subscriber that no
    /// silo serves any more, until its stream is told to
    /// [`Delist`](teatro::system::Delist) it.
    #[builder(default = Capacity::from_const(10))]
    pub delivery_attempts: Capacity,
    /// How long the topic backend waits after the first failed attempt, the
    /// shortest wait. Each further failure in a row doubles the wait, up to
    /// [`delivery_retry_max`](Self::delivery_retry_max).
    ///
    /// A silo without a network also waits this long, every time, before it
    /// offers a request that an ended activation left behind to the grain's
    /// next activations again, once as many as
    /// [`resolve_attempts`](Self::resolve_attempts) ended before taking it.
    /// Zero has it try without a pause.
    #[builder(default = Duration::from_secs(1))]
    pub delivery_retry_every: Duration,
    /// The longest the topic backend waits between attempts to hand over one
    /// item.
    #[builder(default = Duration::from_secs(30))]
    pub delivery_retry_max: Duration,
    /// Whether the waits between attempts are stretched by a random share of
    /// themselves, so silos that failed together do not retry together. The
    /// first wait then lasts between
    /// [`delivery_retry_every`](Self::delivery_retry_every) and twice that.
    #[builder(default = true)]
    pub delivery_retry_jitter: bool,
    /// How many subscribers of one type the topic backend hands one item to
    /// from one task. An item for more subscribers is handed out by as many
    /// tasks as it takes, which run in parallel where the binding allows and
    /// the spawner has room for them; every subscriber gets it at once
    /// either way. [`Capacity::Unbounded`]
    /// hands it to all of them from a single task.
    ///
    /// [`hand_out`](crate::shared::hand_out) does not follow this setting: it
    /// offers an item to all subscribers from the one future it returns.
    #[builder(default = Capacity::from_const(16))]
    pub deliveries_per_task: Capacity,
    /// Size of the first buffer a key, message or reply is encoded into
    /// for another silo or a [persistent channel](crate::channel). Encoding
    /// doubles the buffer after each failure until it reaches
    /// [`frame_limit`](Self::frame_limit).
    #[builder(default = 64)]
    pub encode_buffer_len: usize,
    /// The largest encoded key, message or reply the silo sends to another
    /// one. A message for a [persistent channel](crate::channel) fits within
    /// it together with what an attempt to run it adds, on a silo that is
    /// alone too.
    #[builder(default = teatro::system::DEFAULT_FRAME_LIMIT)]
    pub frame_limit: usize,
}

impl Default for SiloConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// How a periodic reminder spaces its deliveries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Pacing {
    /// Each delivery is due a period after the previous one was due. Missed
    /// deliveries collapse into one late one, the next a full period after it,
    /// and its TTL counts from the latest missed.
    FixedRate,
    /// Each delivery is due a full period after the previous one was handed
    /// over, so a late one delays all that follow.
    FixedDelay,
}

/// How a reminder grain delivers the firings of one reminder and repeats them.
/// A reminder takes the settings of the silo that starts it and keeps them
/// wherever its reminder grain lives. Firings are at least once: see
/// [delivery](crate::reminder#delivery). A firing of which nobody can tell
/// whether it arrived may still run, so it is sent again only once `ack_wait`
/// passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, bon::Builder)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FiringConfig {
    /// Wait before a one-shot that was lost or failed is delivered again,
    /// doubling up to `retry_max`. A firing that could not leave the reminder
    /// grain (full mailbox, or no silo found) always waits exactly this, also
    /// a periodic one until the next is due. Also the longest a turn waits to
    /// learn where the grain lives. Default 1 s.
    #[builder(default = Duration::from_secs(1))]
    pub retry_every: Duration,
    /// Longest wait between deliveries of a lost or failed one-shot. Less than
    /// `retry_every` counts as that. Default 60 s.
    #[builder(default = Duration::from_secs(60))]
    pub retry_max: Duration,
    /// How long to wait for the outcome of a firing before delivering it
    /// again, although it may still arrive. It should outlast the time in the
    /// grain's mailbox plus its turn. Only for firings that may still run; it
    /// never grows. Default 90 s.
    #[builder(default = Duration::from_secs(90))]
    pub ack_wait: Duration,
    /// How often a one-shot is delivered before it is given up and reported;
    /// default unbounded. A full mailbox counts, a message the silo cannot
    /// decode does not, and a firing with no outcome in time counts although
    /// it may still arrive. For a one-shot with a limit or a TTL, a store that
    /// outlives the silo counts each firing before it leaves, at the price of a
    /// save.
    #[builder(default = Capacity::Unbounded)]
    pub attempts: Capacity,
}

/// How long to wait after `failures` in a row: `first`, then twice as long
/// each time, up to `longest`, or `first` if that is longer.
fn doubling(first: Duration, longest: Duration, failures: u32) -> Duration {
    let doubled = failures.saturating_sub(1);
    first
        .saturating_mul(2_u32.saturating_pow(doubled))
        .min(longest.max(first))
}

impl FiringConfig {
    /// How long a firing that was not delivered waits to be delivered
    /// again, after `failures` in a row were lost or failed their turn.
    pub(crate) fn retry_after(&self, failures: u32) -> Duration {
        doubling(self.retry_every, self.retry_max, failures)
    }
}

impl Default for FiringConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of the reminders of one silo. `pacing` and `firings` go with each
/// reminder the silo starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct RemindersConfig {
    /// How periodic reminders started on this silo are spaced. Default
    /// [`Pacing::FixedRate`](crate::reminder::Pacing::FixedRate).
    #[builder(default = Pacing::FixedRate)]
    pub pacing: Pacing,
    /// How firings of reminders started on this silo are delivered and
    /// repeated.
    #[builder(default = FiringConfig::builder().build())]
    pub firings: FiringConfig,
    /// Host of the grain that takes starts and stops.
    #[builder(default = HostConfig::builder().build())]
    pub front: HostConfig,
    /// Host of the reminder grains. By default they retire after 60 s idle and
    /// defer saves for up to 60 s: see [when the table is
    /// saved](crate::reminder#when-the-table-is-saved).
    #[builder(default = HostConfig::builder()
        .idle(Some(Duration::from_secs(60)))
        .defer_for(Some(Duration::from_secs(60)))
        .build())]
    pub reminders: HostConfig,
    /// Host of the reminder grains' store.
    #[builder(default = HostConfig::builder().build())]
    pub store: HostConfig,
    /// How the silo finds reminders whose silo crashed.
    #[builder(default = ScanConfig::builder().build())]
    pub scan: ScanConfig,
}

/// How a silo looks through a shared reminder store for reminders nobody
/// wakes. A silo whose store ends with it never looks. Each look reads every
/// table, and each silo looks for itself, so on a large store raise `every` or
/// switch looking off on all but a few silos that host the grain and are
/// always there. A silo that cannot host the grain never looks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ScanConfig {
    /// Time between looks, besides one at start. `None` or zero never looks,
    /// not even at start. Default 300 s.
    #[builder(required, default = Some(Duration::from_secs(300)))]
    pub every: Option<Duration>,
    /// Tables read at a time, and so reminder grains woken at once, besides
    /// late ones of earlier pages. Default 256.
    #[builder(default = NonZeroUsize::MIN.saturating_add(255))]
    pub page: NonZeroUsize,
    /// How long a look waits for a page's grains to answer before reading the
    /// next. Late ones are still awaited up to the response timeout, on no
    /// more pages at once than fit into it, plus one. Zero waits for none,
    /// with no limit on pages. Default 1 s.
    #[builder(default = Duration::from_secs(1))]
    pub patience: Duration,
    /// Wait before asking again for a page the store failed, doubling up to
    /// `retry_max`. Default 1 s.
    #[builder(default = Duration::from_secs(1))]
    pub retry_every: Duration,
    /// Longest wait for a failed page. Less than `retry_every` counts as that.
    /// Default 60 s.
    #[builder(default = Duration::from_secs(60))]
    pub retry_max: Duration,
    /// Host of the lookout.
    #[builder(default = HostConfig::builder().build())]
    pub host: HostConfig,
}

impl ScanConfig {
    /// How long a page waits to be asked for again, after `failures` in a
    /// row.
    pub(crate) fn retry_after(&self, failures: u32) -> Duration {
        doubling(self.retry_every, self.retry_max, failures)
    }
}

impl Default for ScanConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl Default for RemindersConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a silo's part in a cluster: how it advertises itself, how
/// large its frames may grow and how much its network grains queue.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct ClusterConfig {
    /// Stable name of the silo across restarts, such as the pod name of a
    /// `StatefulSet`; none by default.
    ///
    /// Every directory knows silos by it: a silo starting under a name ends
    /// the lease of the silo that started under it before, so that one's
    /// grains are free at once instead of when its lease runs out. Without a
    /// name, a silo is known by its address alone.
    ///
    /// Start a silo under a name only once the process that had it stopped:
    /// one still running learns of the new one with its next renewal, and
    /// until then, and while the turns it runs last, its grains may run
    /// twice.
    #[builder(into)]
    pub name: Option<String>,
    /// How long the silo's lease in the directory holds without renewal,
    /// and what the silo claimed and advertised with it. A silo that could
    /// not renew its lease for that long is fenced: its virtual activations
    /// stop serving before its claims lapse, since another silo may claim
    /// their grains then. An advertisement left unanswered fences nothing;
    /// the silo asks for it again with its renewals. See
    /// [what is promised](crate::lifecycle#what-is-promised) when a lease lapses.
    #[builder(default = Duration::from_secs(30))]
    pub lease: Duration,
    /// How often the silo renews its lease and advertises again; shorter
    /// than the lease, so a renewal or two may fail without losing it.
    ///
    /// Directories keep a silo's claims for this long past its lease, at
    /// least, so a silo fenced once its lease went unconfirmed still holds
    /// them for this long: its activations keep serving what they queued
    /// until [`fence_margin`](Self::fence_margin) before then.
    ///
    /// That is the window of a fence, which senders wait out. It should be
    /// shorter than [`SiloConfig::response_timeout`], or messages without a
    /// deadline of their own may fail during a fence. A silo starting with
    /// one that is not warns, with the `tracing` feature, and starts.
    #[builder(default = Duration::from_secs(10))]
    pub renew_every: Duration,
    /// How long before its claims lapse in the directory a fenced silo
    /// stops serving, and hands what its activations still queue back to
    /// its silo, which sends each message to the silo that takes the grain
    /// over. It covers the time an activation takes to notice the deadline
    /// and stop, under load. A turn running at the deadline still finishes,
    /// and is saved: the margin should outlast the slowest turn. A write
    /// turn whose save or clear the store answers only after the claims
    /// lapsed gets no reply, even if the store took it, since the silo that
    /// took the grain over may have loaded it before; a read turn, or one
    /// that skipped its save, is still answered.
    #[builder(default = Duration::from_secs(2))]
    pub fence_margin: Duration,
    /// How long a message waits, at least, before its silo asks again where
    /// its grain lives, once the silo holding the grain refused it for
    /// being fenced, or could not be reached. A fenced silo's refusal tells
    /// when its claims lapse, and the message waits until then; it then
    /// waits as long again each time the directory still names a silo that
    /// refuses it or cannot be reached, until another silo takes the grain
    /// over or the message's own deadline passes, or the response timeout
    /// for a message without one. A message fails sooner once the directory
    /// names no silo for the grain, unless a drain is the reason: a message
    /// told so asks again at this pace, for as long, until a silo hosts the
    /// grain.
    ///
    /// It should be shorter than [`SiloConfig::response_timeout`], or a
    /// message without a deadline of its own, the outcome of a call
    /// included, gets no second attempt and may be lost at a drain or a
    /// fence. A silo starting with one that is not warns, with the `tracing`
    /// feature, and starts.
    #[builder(default = Duration::from_secs(1))]
    pub fenced_retry: Duration,
    /// How many silos may forward a request whose grain moved on before it
    /// is refused. One that a silo sends on again, as nobody took it, counts
    /// that silo once. A silo that hosts such grains and drains does not refuse
    /// it, but leaves it with the silo it came from, which tries again until
    /// the request's time runs out.
    #[builder(default = 2)]
    pub max_forwards: u8,
    /// How long before the caller of a call stops waiting a silo that holds
    /// the call for another one gives it up, such as one it sent on to a
    /// silo that is fenced or cannot be reached, or to a full grain; or half of
    /// the time left as it takes the call in, if that is less. One that comes
    /// back to it, as the next silo is fenced, has to have more than the whole
    /// margin left. What is [offered](Self::offers) to a full grain comes back
    /// as long before its time runs out, or after half of the time left if that
    /// is sooner.
    ///
    /// The margin covers the way back, so that the caller hears whether its
    /// call was refused instead of timing out, which tells it nothing. A longer
    /// one gives up calls that a silo might still have taken; with one shorter
    /// than the way back, callers get
    /// [`CallError::NoReply`](teatro::CallError::NoReply) for calls that never
    /// ran.
    #[builder(default = Duration::from_millis(100))]
    pub refusal_margin: Duration,
    /// How many calls and one-way messages to one full grain on another silo
    /// the silo offers at once. One the grain had no room for waits on this
    /// silo, in a queue with later ones to that grain, and those offered wait
    /// at the grain's silo, in line with the senders there. One whose fate
    /// nobody knows counts until the time it had to wait there is over. One
    /// that is given up while it waits never ran: its sender hears so, or
    /// [`Silo::undelivered`](crate::Silo::undelivered) if that heard already
    /// that a one-way message left.
    ///
    /// Higher, each silo that sends to a full grain keeps more tasks and
    /// decoded messages on the grain's silo, and when that crashes more of its
    /// callers may hear [`CallError::NoReply`](teatro::CallError::NoReply) and
    /// more one-way messages may be lost. Lower, its senders get a smaller
    /// share of the grain, as senders on that silo each stand in line, and
    /// fewer messages per round trip. The offers to all
    /// grains together are also bounded by what an unbounded channel of the
    /// binding holds, such as `N` values on embassy.
    #[builder(default = NonZeroUsize::MIN.saturating_add(7))]
    pub offers: NonZeroUsize,
    /// How many calls to other silos may await their replies at once;
    /// a call beyond it does not leave and comes back to its caller. One that
    /// waits for its turn at a full grain, as [`offers`](Self::offers) says,
    /// counts once it left, and while it is kept to leave again.
    ///
    /// How many of the silo's own calls wait for a turn has no limit. The task
    /// that made such a call waits for its end anyway, until the call's
    /// deadline at the latest, and the queue adds one small entry to it. A
    /// limit would only refuse calls that could still be served.
    #[builder(default = Capacity::Unbounded)]
    pub pending_calls: Capacity,
    /// How many one-way messages may be on their way to one peer at once,
    /// until the peer took each into its grain's mailbox or refused it. A
    /// sender beyond it waits for one of them to land, until its message's
    /// deadline or the response timeout. One that a full grain gave back
    /// frees its place, and takes a turn instead of one as it is
    /// [offered](Self::offers) again. Messages that
    /// [find their grain by name](crate::cluster#finding-grains-by-name) count
    /// for each interface as if they went to one peer. One beyond that does
    /// not wait, but goes through the directory. Those to all peers together
    /// are also bounded by what an unbounded channel of the binding holds,
    /// such as `N` values on embassy, so that every place can come back.
    ///
    /// The outcome of a [`LocalCallInto`](teatro::LocalCallInto) takes a place too, but
    /// does not count here, so that no answer waits behind messages, nor a
    /// message behind answers. Outcomes to all peers together are bounded by
    /// an unbounded channel of their own, and one waits only while as many as
    /// that holds are on their way. So are the calls that this silo sends on
    /// for another. On embassy, where a channel allocates all its room at
    /// once, each of these two takes `N` times the size of a peer's address,
    /// two flags and a waker.
    ///
    /// Messages that a [persistent channel](ReplayConfig) keeps take no place
    /// here. Every other one-way message or outcome to another silo, and every
    /// call sent on for one, takes one exchange with the grain that counts
    /// them, also when this is [`Capacity::Unbounded`], since a [drain](crate::Running::drain) waits
    /// until none is on its way. A link must therefore
    /// [settle](crate::Client::settle) every frame it took: each drain waits
    /// for one it never settles, and is cut short.
    #[builder(default = Capacity::from_const(64))]
    pub in_flight: Capacity,
    /// Mailbox of the grain that files replies from other silos, keeps count
    /// of the messages on their way to each peer, and has those to full grains
    /// there take turns. While it is full, a call whose time ran out
    /// hears [`CallError::NoReply`](teatro::CallError::NoReply) even if it
    /// never left.
    #[builder(default = Capacity::Unbounded)]
    pub calls_mailbox: Capacity,
    /// Mailbox of the grain that takes the frames links receive. While it
    /// is full, a call from a peer is refused at once, and any other frame
    /// waits in a queue next to it, without a bound but the binding's: it
    /// stays there until the ingress reads it, even when the link that read
    /// it no longer awaits [`Client::receive`](crate::Client::receive). It
    /// bounds nothing the silo hands to that grain itself, such as messages
    /// to send again and reports of lost ones.
    ///
    /// The ingress reads its mailbox at once unless the silo is overloaded, so
    /// this bounds what it did not read yet. What it read, and what became of
    /// it is not settled, counts for
    /// [`ingress_requests`](Self::ingress_requests) instead.
    #[builder(default = Capacity::Unbounded)]
    pub ingress_mailbox: Capacity,
    /// How many requests of other silos the ingress holds at once, all peers
    /// together, and as many outcomes besides. A call or a one-way message
    /// counts from when the ingress reads it until the mailbox of its grain
    /// holds it: while the grain starts, and while what is
    /// [offered](Self::offers) waits for room. One that this silo sends on
    /// counts until it left, or was given up. Outcomes count apart, as a grain
    /// may wait for one to go on, and requests for that grain.
    ///
    /// At the limit, a call is refused at once, an offered one too, and its
    /// caller hears [`Refusal::Other`](teatro::Refusal::Other), since it is
    /// not its grain that is full. A
    /// one-way message or an outcome waits until fewer are held, in the order
    /// it came, for as long as it would have waited for its grain, both waits
    /// together: its sender does not hear before that it arrived, so the
    /// [`in_flight`](Self::in_flight) and [`offers`](Self::offers) of every
    /// peer bound how many messages wait. Outcomes are bounded only by the
    /// calls whose outcome a grain here waits for. Replies count for nothing
    /// and wait for nothing, nor does what the silo hands itself. Once a drain
    /// has the silo take no more messages of a kind, those that wait, and any
    /// that still come, need no place.
    ///
    /// What the ingress still has to tell the callers whose calls it gave up
    /// does not count: it tells them beside everything else, and while the
    /// binding takes no more tasks, that waits for the links here.
    ///
    /// Have it above `offers` times the number of silos that send to this one:
    /// as many messages may wait here for one full grain, and calls to idle
    /// grains are refused while they take every place. Each place costs the
    /// memory of one request while it is taken, and two small channels, one for
    /// requests and one for outcomes, hold a word for each. On a binding that
    /// bounds every channel, no more are held than these have room for. With
    /// [`Capacity::Unbounded`] nothing is counted.
    #[builder(default = Capacity::from_const(1024))]
    pub ingress_requests: Capacity,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a pool of grains of one interface on a silo.
///
/// A silo that pools a key serves its own messages to it, even while its pool
/// is full. Any other silo draws one of the silos that pool the key for each
/// message, at random. It asks the directory for them once, and then again
/// after [`location_ttl`](Self::location_ttl), so a silo that starts to pool
/// the key gets messages of the others within that time. One that refuses a
/// message, or may not have got it, is drawn no more until the directory is
/// asked again.
///
/// The draw knows nothing of how busy each silo is, and the
/// [`mailbox`](Self::mailbox) is unbounded by default, so it never says that
/// it is full: messages queue where they were drawn to, while another silo may
/// have idle members. A bound is what makes messages pass on: one that finds
/// the mailbox full waits, and is then drawn anew.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct PoolConfig {
    /// How many grains may serve each key at once, each one request at a
    /// time. Members start when a request finds none idle.
    pub members: NonZeroUsize,
    /// Requests each key queues while every member is busy.
    #[builder(default = Capacity::Unbounded)]
    pub mailbox: Capacity,
    /// How many senders to keys the silo does not pool may wait for where
    /// those live, as [`HostConfig::activator`].
    ///
    /// It bounds the activator's mailbox only: senders whose question the
    /// activator already took wait beyond it, without a bound.
    #[builder(default = Capacity::Unbounded)]
    pub activator: Capacity,
    /// For how many keys pooled on other silos the silo remembers which silos
    /// pool them, as [`HostConfig::locations`]. All silos of a key count as
    /// one.
    #[builder(default = Capacity::Unbounded)]
    pub locations: Capacity,
    /// How long the silos of a key are remembered before the directory is asked
    /// again, as [`HostConfig::location_ttl`]. With `None`, a silo that starts
    /// to pool a key may go unnoticed for as long as the others take its
    /// messages.
    #[builder(required, default = Some(Duration::from_secs(30)))]
    pub location_ttl: Option<Duration>,
}

impl PoolConfig {
    /// The settings of a host that reaches pools on other silos.
    pub(crate) fn elsewhere(&self) -> HostConfig {
        HostConfig::builder()
            .activator(self.activator)
            .locations(self.locations)
            .location_ttl(self.location_ttl)
            .build()
    }
}

/// Settings of the grains of one interface on a silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct HostConfig {
    /// How long a virtual activation may receive nothing before it retires;
    /// `None` keeps it until the silo stops.
    #[builder(required, default = None)]
    pub idle: Option<Duration>,
    /// Mailbox of each activation or pinned grain. While it is full, senders
    /// wait for room; those on other silos do so there, but for outcomes
    /// of a [`LocalCallInto`](teatro::LocalCallInto) and what is
    /// [offered](ClusterConfig::offers), which wait here. While the silo drains,
    /// it also bounds how many messages to a virtual grain are taken in
    /// while its activation retires, the others' senders waiting for room
    /// as for a full mailbox, and how many senders wait for the directory
    /// to say where the grain lives, the others asking again later.
    #[builder(default = Capacity::Unbounded)]
    pub mailbox: Capacity,
    /// Mailbox of the interface's activator: how many senders may wait for
    /// it to resolve the mailbox of an activation, or, for a pinned
    /// interface, where a key that other silos pin lives.
    ///
    /// For a pinned interface it bounds the activator's mailbox only: senders
    /// whose question the activator already took wait beyond it, at most
    /// [`mailbox`](Self::mailbox) of them for each key, those past that
    /// asking again until their deadline.
    #[builder(default = Capacity::Unbounded)]
    pub activator: Capacity,
    /// How many deferred turns a virtual activation may hold unsaved; the
    /// one reaching it is saved before the next request runs.
    #[builder(default = Capacity::Unbounded)]
    pub defer_turns: Capacity,
    /// How long the first unsaved deferred turn of a virtual activation may
    /// wait for its save.
    ///
    /// With neither bound, or once the silo was fenced, a deferred turn is
    /// saved like any other.
    /// Deferred turns are also saved by the next turn that saves, and
    /// before the activation ends.
    #[builder(required, default = None)]
    pub defer_for: Option<Duration>,
    /// How many grains living on other silos the interface's activator
    /// remembers the location of. A stateless grain counts once, however many
    /// silos may run it.
    #[builder(default = Capacity::Unbounded)]
    pub locations: Capacity,
    /// How long a remembered location is trusted before the directory is
    /// asked again; `None` trusts it until a link refuses a message there,
    /// or a message there may never have arrived. Of a stateless grain the
    /// silos that may run it are remembered together, one drawn for each
    /// message, and only the silo concerned is left out then.
    ///
    /// It also bounds how long callers go on asking a silo that hangs: once
    /// this long passed since the directory let its claims go, which is
    /// later than `ClusterConfig::lease`, new messages are no longer sent
    /// there. A shorter one costs a directory lookup for each remembered
    /// grain still in use each time it passes.
    #[builder(required, default = Some(Duration::from_secs(30)))]
    pub location_ttl: Option<Duration>,
    /// Whether a silo that may host a grain claims it for itself when no
    /// silo holds it, rather than asking the directory where to place it.
    ///
    /// When this is off, the silo still claims the grain of a message that
    /// another silo sent on to it, or did not take from it, and of one that
    /// came straight from the silo that the directory names for the grain, or
    /// that this silo remembers there. The directory might otherwise name that
    /// other silo again, as it goes on doing until it heard that the silo
    /// drains.
    #[builder(default = true)]
    pub prefer_own_silo: bool,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a drain of a silo, as [`Running::drain`](crate::Running::drain)
/// takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct DrainConfig {
    /// How long the drain may take from when it starts, as the window of
    /// [`Fencer::fence_within`](crate::Fencer::fence_within) bounds a
    /// fence; `None` waits until every activation retired, then for the
    /// response timeout at most until the replies to other silos left, and
    /// then as long as pinned and stateless grains finish something of what
    /// they had taken within each response timeout. The wait for those grains
    /// is skipped when the replies used up the whole response timeout. For
    /// the grains that [outcomes](crate::lifecycle#outcomes-of-calls) started,
    /// and the calls they make, it goes on for another response timeout at
    /// most.
    ///
    /// Once it passed, the drain gives up what still waits for a retiring
    /// grain: the messages taken in for it, and the senders waiting for
    /// the directory to say where it lives. Their calls are refused, the
    /// [silo](crate::Silo::undelivered) hears of the
    /// one-way messages, and later senders to a grain still retiring from a
    /// silo in a cluster wait, as [`Running::drain`](crate::Running::drain)
    /// tells. The drain then returns, reporting that it
    /// was cut short, while the activations still running, the requests still
    /// waiting to be sent again, and the replies still on their way to other
    /// silos, are left to the executor; it
    /// outlasts the window only while a link it already
    /// handed such a message to has not answered, the response timeout at
    /// most.
    ///
    /// The grains of activations still running then stay unavailable until
    /// the silo's lease lapses, a [lease](crate::ClusterConfig::lease) and a
    /// [renewal period](crate::ClusterConfig::renew_every) after it was last
    /// renewed, or until they end, if that is sooner. So a window should
    /// outlast the slowest turn.
    #[builder(required, default = None)]
    pub window: Option<Duration>,
}

impl Default for DrainConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a persistent channel, which keeps the one-way messages to the
/// grains of its interfaces in a log until they took effect.
///
/// What a channel keeps for one grain is a *line*, and what a line holds are
/// *entries*. The channel hands a grain the oldest of them together, as an
/// *attempt*, one attempt at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ReplayConfig {
    /// How many entries an attempt carries at most. The grain saves once for
    /// all of them if its turns
    /// [defer](teatro::Persistence::Defer), and else once for each.
    #[builder(default = NonZeroUsize::MIN.saturating_add(31))]
    pub entries: NonZeroUsize,
    /// How many bytes of messages an attempt carries at most, and never more
    /// than fit in a frame of [`SiloConfig::frame_limit`] together with
    /// what the attempt adds. A larger message goes alone.
    #[builder(default = teatro::system::DEFAULT_FRAME_LIMIT)]
    pub bytes: usize,
    /// How long an attempt may run: no further entry begins after that, and
    /// what is left comes with the next attempt. An attempt that did not end
    /// within this and a [response timeout](SiloConfig::response_timeout)
    /// counts as failed.
    #[builder(default = Duration::from_secs(10))]
    pub limit: Duration,
    /// How many lines may have an attempt under way at once, each of which
    /// holds its messages in memory. A grain that does not answer takes one of
    /// these places until its attempt counts as failed.
    #[builder(default = Capacity::from_const(64))]
    pub under_way: Capacity,
    /// How many entries one line holds. A message beyond them is refused as
    /// [`Full`](teatro::Refusal::Full), so that a grain that is stuck leaves
    /// room for the others.
    #[builder(default = Capacity::from_const(1024))]
    pub line: Capacity,
    /// How many entries the channel holds for all grains together. A message
    /// beyond them is refused in the same way.
    #[builder(default = Capacity::from_const(65_536))]
    pub room: Capacity,
    /// How many messages the channel has its log store in one
    /// [`Append`](teatro::system::Append) at most. It asks for one at a time,
    /// so the messages beyond wait for the next one, while the time of their
    /// senders runs on. If a log cannot store as many at once as it is sent,
    /// it stores none of them, and all their senders hear so.
    /// [`Capacity::Unbounded`] is for a log without such a limit: a request
    /// then carries all that waits, up to [`append_bytes`](Self::append_bytes).
    #[builder(default = Capacity::from_const(1000))]
    pub append_entries: Capacity,
    /// How many bytes of encoded messages one such request carries at most. A
    /// larger message goes alone. With [`Capacity::Unbounded`] their size does
    /// not count, and only [`append_entries`](Self::append_entries) limits a
    /// request.
    #[builder(default = Capacity::from_const(8 * 1024 * 1024))]
    pub append_bytes: Capacity,
    /// How long a line waits after its first failed attempt, and the channel
    /// after its log first gave no answer. Each further failure in a row
    /// doubles the wait, up to [`retry_max`](Self::retry_max). An attempt also
    /// fails when its grain just moved to another silo, so a long wait delays
    /// the messages of every grain that moves.
    ///
    /// The channel also asks its log which it is when the log fails at a
    /// request or does not answer it, and sends it nothing else until that is
    /// answered. Meanwhile no message is stored or deleted, and those it did
    /// not read yet wait for their attempt. While the log goes on failing but
    /// says that it is the same, it is asked again after this long at the
    /// earliest, unless an [`Append`](teatro::system::Append) had no answer:
    /// then it is asked at once.
    #[builder(default = Duration::from_millis(100))]
    pub retry_every: Duration,
    /// The longest such wait, which is also how often an entry that its grain
    /// cannot run is tried again. An entry for a grain that no silo hosts is
    /// told to be [held](teatro::system::link::Loss::Held) only after a wait
    /// this long. With a short one, that is also told of a silo that only
    /// restarts.
    #[builder(default = Duration::from_secs(30))]
    pub retry_max: Duration,
    /// Whether these waits are stretched by a random share of themselves, so
    /// that lines that failed together are not tried again together.
    #[builder(default = true)]
    pub retry_jitter: bool,
    /// How many lines the channel asks its log for at once as it starts.
    #[builder(default = NonZeroUsize::MIN.saturating_add(255))]
    pub page: NonZeroUsize,
    /// Mailbox of the channel. A sender waits for room in it as long as for
    /// room in the mailbox of a grain.
    #[builder(default = Capacity::Unbounded)]
    pub mailbox: Capacity,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// When the deferred turns of a virtual activation are saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Deferral {
    /// How many unsaved deferred turns trigger a save.
    pub(crate) turns: Capacity,
    /// How long the first unsaved deferred turn waits for its save.
    pub(crate) within: Option<Duration>,
}

impl Deferral {
    /// Deferred turns are saved like any other.
    pub(crate) const NEVER: Self = Self {
        turns: Capacity::Unbounded,
        within: None,
    };

    pub(crate) fn of(config: &HostConfig) -> Self {
        Self {
            turns: config.defer_turns,
            within: config.defer_for,
        }
    }

    /// Whether a deferred turn may reply before it is saved.
    pub(crate) const fn defers(&self) -> bool {
        matches!(self.turns, Capacity::Bounded(_)) || self.within.is_some()
    }
}

/// How an activator places grains and remembers where other silos hold
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Locating {
    /// How many locations of grains on other silos it keeps.
    pub(crate) locations: Capacity,
    /// How long a remembered location is trusted.
    pub(crate) ttl: Option<Duration>,
    /// Whether it claims grains for its silo before asking the directory.
    pub(crate) prefer_own_silo: bool,
    /// Whether messages for its grains may find them by name, over the
    /// interface's grain link.
    pub(crate) by_name: bool,
}

impl Locating {
    pub(crate) fn of(config: &HostConfig) -> Self {
        Self {
            locations: config.locations,
            ttl: config.location_ttl,
            prefer_own_silo: config.prefer_own_silo,
            by_name: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use super::FiringConfig;

    const fn seconds(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[test]
    fn waits_double_with_each_failure_up_to_a_minute() {
        let config = FiringConfig::default();
        let waits = [0, 1, 2, 3, 6, 7, u32::MAX].map(|failures| config.retry_after(failures));
        assert_eq!(waits, [1, 1, 2, 4, 32, 60, 60].map(seconds));
    }

    #[test]
    fn waits_too_long_to_represent_do_not_overflow() {
        let config = FiringConfig::builder()
            .retry_every(Duration::MAX / 3)
            .retry_max(Duration::MAX)
            .build();
        assert_eq!(config.retry_after(3), Duration::MAX);
        assert_eq!(config.retry_after(u32::MAX), Duration::MAX);
    }

    #[test]
    fn a_limit_under_the_first_wait_never_shortens_it() {
        let config = FiringConfig::builder()
            .retry_every(seconds(5))
            .retry_max(seconds(1))
            .build();
        assert_eq!([1, 2, 9].map(|n| config.retry_after(n)), [seconds(5); 3]);
    }
}
