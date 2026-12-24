//! Give each silo the secret that its ids derive from.
//!
//! Silos in a cluster need ids that no other silo draws. They all derive from
//! one [`Seed`], which your program draws once at each start, before it binds a
//! listener or opens a directory. A silo without a network takes none.
//!
//! # Drawing a seed
//!
//! - On an operating system, call `teatro_tokio::seed()`. If it fails, do not
//!   start the silo: nothing falls back to a weaker source.
//! - On a board, read sixteen bytes from the hardware random number generator:
//!
//! ```
//! use teatro_silo::seed::Seed;
//!
//! fn seed(mut fill: impl FnMut(&mut [u8])) -> Seed {
//!     let mut key = [0; 16];
//!     fill(&mut key);
//!     Seed::from_bytes(key)
//! }
//! ```
//!
//! For several silos in one process, draw one seed and give each silo a
//! [`child`](Seed::child) of it.
//!
//! # What a seed must keep to
//!
//! **Every start of every silo needs a seed of its own.** Two silos with one
//! seed have the same incarnation and draw the same ids. A board that boots
//! from a cloned image, or has a weak generator, repeats its seed. Nothing can
//! tell; only the source can prevent it.
//!
//! Whoever knows a seed can predict its ids, so keep it secret. Its
//! [`Debug`](core::fmt::Debug) shows none of its bytes, and it has no
//! [`Default`].
//!
//! # What derives from it
//!
//! The incarnation of the silo, its directory session, and the draws that
//! spread its lookups and retries. Each has a [`Domain`], so that values drawn
//! for one tell nothing about those of another.

use core::fmt;
use core::hash::Hasher as _;

use siphasher::sip::SipHasher24;
use siphasher::sip128::Hasher128 as _;
use siphasher::sip128::SipHasher24 as SipHasher128;

/// The secret a silo derives its ids from.
///
/// Every start of every silo needs one of its own, from a source of randomness
/// you trust: see [what a seed must keep
/// to](crate::seed#what-a-seed-must-keep-to).
#[derive(Clone, Copy)]
pub struct Seed([u8; 16]);

/// What a value drawn from a [`Seed`] is for: values drawn for one domain
/// tell nothing about those drawn for another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Domain {
    /// The incarnation of a silo's listener.
    Incarnation,
    /// The session a silo holds in its directory.
    Session,
    /// The choice among the silos advertising a grain.
    Locate,
    /// The jitter of waits between attempts.
    Pace,
    /// When a silo looks through a store for reminders that are due.
    Scan,
}

impl Domain {
    const fn label(self) -> u64 {
        match self {
            Self::Incarnation => 2,
            Self::Session => 3,
            Self::Locate => 5,
            Self::Pace => 6,
            Self::Scan => 7,
        }
    }
}

/// What a hash of the seed derives.
#[derive(Clone, Copy)]
enum Purpose {
    Mix,
    Child,
    Draws,
    MixBytes,
}

impl Purpose {
    const fn label(self) -> u8 {
        match self {
            Self::Mix => 1,
            Self::Child => 2,
            Self::Draws => 3,
            Self::MixBytes => 4,
        }
    }
}

impl Seed {
    /// The seed made of `key`, sixteen bytes from a source of randomness
    /// that gives other bytes on every start of every silo.
    #[must_use]
    pub const fn from_bytes(key: [u8; 16]) -> Self {
        Self(key)
    }

    /// A value for `domain`, fixed by this seed and `inputs`: the same
    /// seed and inputs mix to the same value, and any other mix to values
    /// unrelated to it, which nobody without the seed can predict.
    #[must_use]
    pub fn mix(&self, domain: Domain, inputs: &[u64]) -> u64 {
        let mut hasher = SipHasher24::new_with_key(&self.0);
        absorb(&mut hasher, Purpose::Mix, domain.label(), inputs);
        hasher.finish()
    }

    /// [`mix`](Self::mix), also fixed by `bytes`, such as the encoded key
    /// of a grain.
    #[must_use]
    pub fn mix_bytes(&self, domain: Domain, inputs: &[u64], bytes: &[u8]) -> u64 {
        let mut hasher = SipHasher24::new_with_key(&self.0);
        absorb(&mut hasher, Purpose::MixBytes, domain.label(), inputs);
        let count = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        hasher.write(&count.to_le_bytes());
        hasher.write(bytes);
        hasher.finish()
    }

    /// The `n`th seed derived from this one, for the members of a cluster
    /// that runs in one process from one seed: each draws ids of its own.
    #[must_use]
    pub fn child(&self, n: u64) -> Self {
        Self(self.derive(Purpose::Child, n))
    }

    /// The ids this seed draws for `domain`, one after the other.
    #[must_use]
    pub fn draws(&self, domain: Domain) -> Draws {
        Draws {
            key: self.derive(Purpose::Draws, domain.label()),
            next: 0,
        }
    }

    fn derive(&self, purpose: Purpose, label: u64) -> [u8; 16] {
        let mut hasher = SipHasher128::new_with_key(&self.0);
        absorb(&mut hasher, purpose, label, &[]);
        hasher.finish128().as_bytes()
    }
}

impl fmt::Debug for Seed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Seed").finish_non_exhaustive()
    }
}

/// Ids drawn one after the other from a [`Seed`] for one [`Domain`]: each
/// is a keyed hash of a counter, so they are unpredictable without the
/// seed, and repeat only by chance, as any two random 64-bit values do.
///
/// Its [`Debug`](fmt::Debug) shows none of its key.
pub struct Draws {
    key: [u8; 16],
    next: u64,
}

impl Draws {
    /// The next id.
    pub fn draw(&mut self) -> u64 {
        let mut hasher = SipHasher24::new_with_key(&self.key);
        hasher.write(&self.next.to_le_bytes());
        self.next = self.next.wrapping_add(1);
        hasher.finish()
    }
}

impl fmt::Debug for Draws {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Draws").finish_non_exhaustive()
    }
}

/// Feed `purpose`, `label` and `inputs` to `hasher`, each as little-endian
/// bytes, so that every platform hashes them alike, and with the number of
/// inputs, so that no two lists of inputs feed the same bytes.
fn absorb(hasher: &mut impl core::hash::Hasher, purpose: Purpose, label: u64, inputs: &[u64]) {
    hasher.write(&[purpose.label()]);
    hasher.write(&label.to_le_bytes());
    let count = u64::try_from(inputs.len()).unwrap_or(u64::MAX);
    hasher.write(&count.to_le_bytes());
    for input in inputs {
        hasher.write(&input.to_le_bytes());
    }
}
