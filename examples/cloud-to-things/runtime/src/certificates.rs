//! The certificates by which the cloud and its edges know each other: one
//! authority, one certificate that every cloud silo presents and one for each
//! edge.
//!
//! A certificate says who its holder is, by the URI among its names
//! ([`CLOUD_IDENTITY`], [`edge_identity`]), and where its server is reached, by
//! a DNS name or an IP address.
//!
//! The certificates of silos expire, as [`Validity`] says, and a cloud silo
//! ends an edge's session with its certificate. The authority's own does not.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::net::IpAddr;
use core::time::Duration;
use std::fs;
use std::io;
use std::io::Write as _;
use std::path::Path;

use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::DnType;
use rcgen::IsCa;
use rcgen::Issuer;
use rcgen::KeyPair;
use rcgen::SanType;
use teatro_tonic::Tls;
use teatro_tonic::TonicConfig;
use time::OffsetDateTime;
use tonic::transport::Certificate;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Identity;
use tonic::transport::ServerTlsConfig;

/// Who every cloud silo is.
pub const CLOUD_IDENTITY: &str = "urn:hvac:cloud";

/// Who the edge called `name` is.
#[must_use]
pub fn edge_identity(name: &str) -> String {
    format!("urn:hvac:edge:{name}")
}

/// The file of the authority's certificate in a directory of certificates.
const AUTHORITY: &str = "ca";

/// When a certificate is good.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct Validity {
    /// How long before it is made it starts, for peers whose clock is behind.
    #[builder(default = Duration::from_hours(1))]
    pub backdate: Duration,
    /// How long it is good for from then on.
    #[builder(default = Duration::from_hours(365 * 24))]
    pub lifetime: Duration,
}

impl Default for Validity {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// `duration` as the certificates' clock counts it.
fn counted(duration: Duration) -> time::Duration {
    time::Duration::try_from(duration).unwrap_or(time::Duration::MAX)
}

/// What became of a certificate that was to be provided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provided {
    /// A new one is in the files.
    Written,
    /// The files are as they were.
    Kept,
}

/// The authority that certifies the cloud and its edges.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    certificate: String,
    key: String,
    /// Whether it was made now, so that it signed nothing kept from before.
    made: bool,
}

impl core::fmt::Debug for Authority {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Authority").finish_non_exhaustive()
    }
}

/// What the authority's own certificate says, the same every time, so that the
/// key is all it takes to sign again.
fn authority_params() -> CertificateParams {
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, "hvac authority");
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params
}

impl Authority {
    /// A new authority, with a key of its own.
    ///
    /// # Errors
    ///
    /// When no key or certificate can be made.
    pub fn new() -> Result<Self, rcgen::Error> {
        let key = KeyPair::generate()?;
        let certificate = authority_params().self_signed(&key)?.pem();
        Ok(Self {
            certificate,
            key: key.serialize_pem(),
            issuer: Issuer::new(authority_params(), key),
            made: true,
        })
    }

    /// The authority kept in `directory`, or a new one that is kept there
    /// from now on.
    ///
    /// # Errors
    ///
    /// When the files cannot be read or written, hold no key, or are a
    /// certificate without its key: a new authority would take its place.
    pub fn open(directory: &Path) -> io::Result<Self> {
        let [certificate, key] = files(directory, AUTHORITY);
        if key.try_exists()? {
            let key = fs::read_to_string(key)?;
            let pair = KeyPair::from_pem(&key).map_err(io::Error::other)?;
            return Ok(Self {
                certificate: fs::read_to_string(certificate)?,
                issuer: Issuer::new(authority_params(), pair),
                key,
                made: false,
            });
        }
        if certificate.try_exists()? {
            return Err(io::Error::other(format!(
                "{} is there without its key: bring {} back, or remove both for a new authority",
                certificate.display(),
                key.display()
            )));
        }
        let new = Self::new().map_err(io::Error::other)?;
        write(directory, AUTHORITY, &new.certificate, &new.key)?;
        Ok(new)
    }

    /// Have `directory` hold a certificate called `name` of `identity`, for
    /// `host`: the one it has, unless it is to be renewed or the authority
    /// that signed it is gone, and a new one otherwise.
    ///
    /// # Errors
    ///
    /// When no certificate can be made, or the files not be written.
    pub fn provide(
        &self,
        directory: &Path,
        name: &str,
        (identity, host): (&str, &str),
        validity: &Validity,
        renew: bool,
    ) -> io::Result<Provided> {
        let [certificate, key] = files(directory, name);
        if !renew && !self.made && certificate.try_exists()? && key.try_exists()? {
            return Ok(Provided::Kept);
        }
        self.certify(identity, host, validity)
            .map_err(io::Error::other)?
            .write(directory, name)?;
        Ok(Provided::Written)
    }

    /// Whether [`open`](Self::open) or [`new`](Self::new) made it, rather
    /// than finding it.
    #[must_use]
    pub const fn is_new(&self) -> bool {
        self.made
    }

    /// Certify `identity`, whose server is reached at `host`, a DNS name or
    /// an IP address, for as long as `validity` says.
    ///
    /// # Errors
    ///
    /// When the names cannot be written in a certificate.
    pub fn certify(
        &self,
        identity: &str,
        host: &str,
        validity: &Validity,
    ) -> Result<Certified, rcgen::Error> {
        let key = KeyPair::generate()?;
        let mut params = CertificateParams::default();
        let now = OffsetDateTime::now_utc();
        params.not_before = now.saturating_sub(counted(validity.backdate));
        params.not_after = params.not_before.saturating_add(counted(validity.lifetime));
        params.distinguished_name.push(DnType::CommonName, identity);
        let host = match host.parse::<IpAddr>() {
            Ok(address) => SanType::IpAddress(address),
            Err(_a_name) => SanType::DnsName(host.try_into()?),
        };
        params.subject_alt_names = Vec::from([SanType::URI(identity.try_into()?), host]);
        Ok(Certified {
            authority: self.certificate.clone(),
            certificate: params.signed_by(&key, &self.issuer)?.pem(),
            key: key.serialize_pem(),
        })
    }
}

/// What one silo presents and whom it trusts, in PEM.
#[derive(Clone)]
pub struct Certified {
    /// The certificate of the authority that certifies the peers.
    pub authority: String,
    /// The silo's own certificate.
    pub certificate: String,
    /// Its private key.
    pub key: String,
}

impl core::fmt::Debug for Certified {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Certified").finish_non_exhaustive()
    }
}

impl Certified {
    /// The certificate called `name` in `directory`, with its key and the
    /// authority's certificate.
    ///
    /// # Errors
    ///
    /// When a file cannot be read.
    pub fn read(directory: &Path, name: &str) -> io::Result<Self> {
        let [certificate, key] = files(directory, name);
        let [authority, _] = files(directory, AUTHORITY);
        Ok(Self {
            authority: fs::read_to_string(authority)?,
            certificate: fs::read_to_string(certificate)?,
            key: fs::read_to_string(key)?,
        })
    }

    /// Keep the certificate and its key in `directory` under `name`, the key
    /// readable by the owner of the files only.
    ///
    /// # Errors
    ///
    /// When a file cannot be written.
    pub fn write(&self, directory: &Path, name: &str) -> io::Result<()> {
        write(directory, name, &self.certificate, &self.key)
    }

    /// `base` over mutual TLS: its server presents this certificate and takes
    /// only clients of the authority, and its links present it too.
    #[must_use]
    pub fn settings(&self, base: TonicConfig) -> TonicConfig {
        let authority = Certificate::from_pem(&self.authority);
        let identity = Identity::from_pem(&self.certificate, &self.key);
        let tls = Tls {
            server: ServerTlsConfig::new()
                .identity(identity.clone())
                .client_ca_root(authority.clone()),
            client: ClientTlsConfig::new()
                .ca_certificate(authority)
                .identity(identity),
        };
        TonicConfig {
            tls: Some(tls),
            ..base
        }
    }
}

/// The files of the certificate called `name` and of its key.
fn files(directory: &Path, name: &str) -> [std::path::PathBuf; 2] {
    [
        directory.join(format!("{name}.pem")),
        directory.join(format!("{name}.key")),
    ]
}

fn write(directory: &Path, name: &str, certificate: &str, key: &str) -> io::Result<()> {
    fs::create_dir_all(directory)?;
    let [certificate_file, key_file] = files(directory, name);
    fs::write(certificate_file, certificate)?;
    // A file that exists keeps its mode, so the key gets one of its own.
    match fs::remove_file(&key_file) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        Ok(()) | Err(_) => {}
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(key_file)?.write_all(key.as_bytes())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, reason = "tests fail loudly")]

    use super::*;

    fn provide(authority: &Authority, directory: &Path, name: &str, renew: bool) -> Provided {
        let who = (CLOUD_IDENTITY, "127.0.0.1");
        authority
            .provide(directory, name, who, &Validity::default(), renew)
            .unwrap()
    }

    fn read(directory: &Path, file: &str) -> String {
        fs::read_to_string(directory.join(file)).unwrap()
    }

    #[test]
    fn a_certificate_stays_until_it_is_renewed_or_its_authority_is_gone() {
        let kept = tempfile::tempdir().unwrap();
        let directory = kept.path();
        let authority = Authority::open(directory).unwrap();
        assert_eq!(
            provide(&authority, directory, "cloud", false),
            Provided::Written
        );
        let first = [read(directory, "cloud.pem"), read(directory, "cloud.key")];

        let authority = Authority::open(directory).unwrap();
        assert_eq!(
            provide(&authority, directory, "cloud", false),
            Provided::Kept
        );
        assert_eq!(
            first,
            [read(directory, "cloud.pem"), read(directory, "cloud.key")]
        );
        assert_eq!(
            provide(&authority, directory, "cloud", true),
            Provided::Written
        );
        assert_ne!(first[0], read(directory, "cloud.pem"));

        fs::remove_file(directory.join("ca.pem")).unwrap();
        fs::remove_file(directory.join("ca.key")).unwrap();
        let other = Authority::open(directory).unwrap();
        assert_eq!(
            provide(&other, directory, "cloud", false),
            Provided::Written
        );
    }

    #[test]
    fn an_authority_without_its_key_is_not_replaced() {
        let kept = tempfile::tempdir().unwrap();
        let directory = kept.path();
        Authority::open(directory).unwrap();
        let certificate = read(directory, "ca.pem");
        fs::remove_file(directory.join("ca.key")).unwrap();
        assert!(Authority::open(directory).is_err());
        assert_eq!(certificate, read(directory, "ca.pem"));
    }

    #[cfg(unix)]
    #[test]
    fn keys_are_for_their_owner_only_after_every_run() {
        use std::os::unix::fs::PermissionsExt as _;

        let kept = tempfile::tempdir().unwrap();
        let directory = kept.path();
        for renew in [false, false, true] {
            let authority = Authority::open(directory).unwrap();
            provide(&authority, directory, "cloud", renew);
            provide(&authority, directory, "edge-1", true);
            for name in ["ca.key", "cloud.key", "edge-1.key"] {
                let held = fs::metadata(directory.join(name)).unwrap();
                assert_eq!(held.permissions().mode() & 0o777, 0o600, "{name}");
            }
        }
    }
}
