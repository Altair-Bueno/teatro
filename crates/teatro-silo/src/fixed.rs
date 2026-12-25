//! A directory for two silos that know where each interface lives.
//!
//! In a cluster a directory usually keeps a table that every silo reads. Two
//! silos that share out their interfaces for good need none: a
//! [`FixedDirectory`] is told which interfaces its own silo hosts, and takes
//! every other one to live on the only other silo, its peer. It exchanges no
//! messages and its lease never lapses, so it suits the two cores of one chip,
//! for which `teatro_embassy::cores` has the link.
//!
//! What can change is the peer: it is off, up, or up in a later run, which has
//! another address. The directory asks for it before each answer, by a function
//! that you give it, so whatever knows the peer will do: a link, a pin of the
//! chip or a constant.
//!
//! | The interface is | and the peer is | [`Locate`]        | [`Claim`]          |
//! | ---------------- | --------------- | ----------------- | ------------------ |
//! | its own          | anything        | here              | granted            |
//! | another's        | up              | at the peer       | held by the peer   |
//! | another's        | off             | nowhere           | no reply           |
//!
//! Both silos must agree on who hosts what. If both take an interface for their
//! own, a grain of it can run on both at once.
//!
//! # Example
//!
//! ```
//! use teatro::placement::Anywhere;
//! use teatro_silo::fixed::FixedDirectory;
//!
//! #[teatro::interface(name = "doc.motor", version = 1, key = u8, placement = Anywhere)]
//! pub trait MotorApi {
//!     fn halt();
//! }
//!
//! // This silo is 1, and its peer is always up as 2.
//! let directory: FixedDirectory<Vec<u8>, u32, _> =
//!     FixedDirectory::new(1, || Some(2)).hosting::<MotorApi>();
//! # let _ = directory;
//! ```

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use duplicate::duplicate;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;

/// The directory of a silo with one peer, each with interfaces of its own. See
/// [the module](self).
///
/// `B` are the buffers of the silo's cluster, `P` the addresses there, and `F`
/// says who the peer is.
#[derive(Dispatch)]
#[dispatch(writes)]
pub struct FixedDirectory<B: 'static, P: 'static, F: FnMut() -> Option<P> + 'static> {
    me: P,
    own: Vec<Fingerprint>,
    peer: F,
    buffers: PhantomData<fn() -> B>,
}

impl<B: 'static, P: 'static, F: FnMut() -> Option<P> + 'static> FixedDirectory<B, P, F> {
    /// The directory of the silo `me`, which hosts nothing yet. `peer` says who
    /// the other silo is now, and `None` that it is off. It is called in the
    /// directory's turn, so it must not wait.
    #[must_use]
    pub const fn new(me: P, peer: F) -> Self {
        Self {
            me,
            own: Vec::new(),
            peer,
            buffers: PhantomData,
        }
    }

    /// The silo hosts the grains of `I`, whatever their key.
    #[must_use]
    pub fn hosting<I: GrainInterface>(mut self) -> Self {
        self.own.push(Fingerprint::interface::<I>());
        self
    }
}

impl<B: 'static, P: Clone + 'static, F: FnMut() -> Option<P> + 'static> FixedDirectory<B, P, F> {
    fn locate(&mut self, interface: Fingerprint) -> Located<P> {
        let holder = if self.own.contains(&interface) {
            Some(self.me.clone())
        } else {
            (self.peer)()
        };
        holder.map_or(Located::Nowhere, Located::At)
    }

    fn claim(&mut self, interface: Fingerprint) -> Result<Result<(), Claimed<P>>, NoReply> {
        if self.own.contains(&interface) {
            return Ok(Ok(()));
        }
        (self.peer)().map(|peer| Err(Claimed(peer))).ok_or(NoReply)
    }
}

impl<B: 'static, P: fmt::Debug + 'static, F: FnMut() -> Option<P> + 'static> fmt::Debug
    for FixedDirectory<B, P, F>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FixedDirectory")
            .field("me", &self.me)
            .field("own", &self.own)
            .finish_non_exhaustive()
    }
}

impl<B: 'static, P: 'static, F: FnMut() -> Option<P> + 'static> Grain for FixedDirectory<B, P, F> {
    type Interface = DirectoryApi<B, P>;
    type Error = NoReply;
}

impl<B: 'static, P: 'static, F: FnMut() -> Option<P> + 'static> Pinned for FixedDirectory<B, P, F> {}

duplicate! {
[
    message        reply                      agreed;
    [Renew]        [Result<Term, Superseded>] [Ok(Term::OPENING)];
    [Leave]        [()]                       [()];
    [Advertise<B>] [()]                       [()];
    [Release<B>]   [()]                       [()];
]
impl<B: 'static, P: 'static, F: FnMut() -> Option<P> + 'static, X> Handle<message, X>
    for FixedDirectory<B, P, F>
{
    fn handle(&mut self, _: message, _: &mut X) -> impl Future<Output = Result<reply, NoReply>> {
        ready(Ok(agreed))
    }
}
}

impl<B, P, F, X> Handle<Locate<B, P>, X> for FixedDirectory<B, P, F>
where
    B: 'static,
    P: Clone + 'static,
    F: FnMut() -> Option<P> + 'static,
{
    fn handle(
        &mut self,
        asked: Locate<B, P>,
        _: &mut X,
    ) -> impl Future<Output = Result<Located<P>, NoReply>> {
        ready(Ok(self.locate(asked.interface)))
    }
}

impl<B, P, F, X> Handle<Claim<B, P>, X> for FixedDirectory<B, P, F>
where
    B: 'static,
    P: Clone + 'static,
    F: FnMut() -> Option<P> + 'static,
{
    fn handle(
        &mut self,
        asked: Claim<B, P>,
        _: &mut X,
    ) -> impl Future<Output = Result<Result<(), Claimed<P>>, NoReply>> {
        ready(self.claim(asked.interface))
    }
}

#[cfg(test)]
mod tests {
    use teatro::Anywhere;
    use teatro::NoReply;
    use teatro::runtime::Fingerprint;
    use teatro::system::Claimed;
    use teatro::system::Located;

    use super::FixedDirectory;

    #[teatro::interface(name = "test.fixed.own", version = 1, key = u8, placement = Anywhere)]
    trait OwnApi {
        fn rest();
    }

    #[teatro::interface(name = "test.fixed.far", version = 1, key = u8, placement = Anywhere)]
    trait FarApi {
        fn work();
    }

    const ME: u32 = 1;

    /// What it says of an interface of its own never changes, and of another
    /// one it follows the function.
    #[test]
    fn grains_of_the_other_silo_are_where_it_is_now() {
        let mut runs = [None, Some(7), Some(9), None]
            .into_iter()
            .flat_map(|run| [run; 2]);
        let mut directory = FixedDirectory::<&[u8], u32, _>::new(ME, move || runs.next().flatten())
            .hosting::<OwnApi>();
        let own = Fingerprint::interface::<OwnApi>();
        let far = Fingerprint::interface::<FarApi>();
        for run in [None, Some(7), Some(9), None] {
            assert_eq!(directory.locate(own), Located::At(ME));
            assert_eq!(directory.claim(own), Ok(Ok(())));
            let (at, claimed) = run.map_or((Located::Nowhere, Err(NoReply)), |run| {
                (Located::At(run), Ok(Err(Claimed(run))))
            });
            assert_eq!(directory.locate(far), at);
            assert_eq!(directory.claim(far), claimed);
        }
    }
}
