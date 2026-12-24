//! What a stream says of an entry and of a mark besides the payload, in
//! subjects and headers: numbers are decimal, and durations are nanoseconds.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use alloc::vec::Vec;
use core::time::Duration;

use async_nats::HeaderMap;
use teatro::persistence::ChannelId;
use teatro::system::log::Line;
use teatro::system::log::Logged;
use teatro::wire::Fingerprint;

use super::fence::Mark;
use super::fence::Owner;
use crate::headers;
use crate::headers::MESSAGE;
use crate::headers::Unreadable;
use crate::headers::decimal;
use crate::headers::digits;
use crate::headers::fingerprint;
use crate::headers::optional;
use crate::headers::required;

const EXPIRES: &str = "Teatro-Expires";
const CHANNEL: &str = "Teatro-Channel";
const OWNER: &str = "Teatro-Owner";
/// The newest position given out before the mark, unless there was none.
const NEWEST: &str = "Teatro-Newest";

/// The subject of the entries of `line`.
pub(super) fn subject(prefix: &str, line: &Line) -> String {
    let interface = headers::hex(line.interface);
    format!("{prefix}.entry.{interface}.k{}", hex::encode(&line.key))
}

/// The line whose [`subject`] this is.
pub(super) fn line(prefix: &str, subject: &str) -> Option<Line> {
    let rest = subject.strip_prefix(prefix)?.strip_prefix(".entry.")?;
    let (interface, key) = rest.split_once(".k")?;
    Some(Line {
        interface: fingerprint(interface)?,
        key: hex::decode(key).ok()?,
    })
}

/// The subject of the mark.
pub(super) fn mark_subject(prefix: &str) -> String {
    format!("{prefix}.mark")
}

pub(super) fn write(message: Fingerprint, expires: Option<Duration>) -> HeaderMap {
    let mut told = HeaderMap::new();
    told.insert(MESSAGE, headers::hex(message));
    if let Some(expires) = expires {
        told.insert(EXPIRES, expires.as_nanos().to_string());
    }
    told
}

pub(super) fn read(
    position: u64,
    told: &HeaderMap,
    payload: Vec<u8>,
) -> Result<Logged, Unreadable> {
    let nanos = optional(told, EXPIRES, |text| {
        decimal(text).filter(|&nanos| nanos <= Duration::MAX.as_nanos())
    })?;
    Ok(Logged {
        position,
        message: required(told, MESSAGE, fingerprint)?,
        payload,
        expires: nanos.map(Duration::from_nanos_u128),
    })
}

pub(super) fn write_mark(mark: &Mark) -> HeaderMap {
    let Mark {
        channel,
        owner,
        newest,
    } = mark;
    let mut told = HeaderMap::new();
    told.insert(CHANNEL, hex::encode(channel.to_bytes()));
    told.insert(OWNER, owner.to_string());
    if let Some(newest) = newest {
        told.insert(NEWEST, newest.to_string());
    }
    told
}

pub(super) fn read_mark(told: &HeaderMap) -> Result<Mark, Unreadable> {
    let channel = |text: &str| {
        let mut bytes = [0; 16];
        hex::decode_to_slice(text, &mut bytes).ok()?;
        Some(ChannelId::from_bytes(bytes))
    };
    Ok(Mark {
        channel: required(told, CHANNEL, channel)?,
        owner: Owner(required(told, OWNER, digits)?),
        newest: optional(told, NEWEST, decimal)?,
    })
}

#[cfg(test)]
mod tests {
    use alloc::collections::BTreeMap;
    use core::time::Duration;

    use async_nats::HeaderMap;
    use insta::assert_debug_snapshot;
    use rstest::rstest;
    use teatro::persistence::ChannelId;
    use teatro::system::log::Line;
    use teatro::wire::Fingerprint;

    use super::Mark;
    use super::Owner;
    use super::line;
    use super::read;
    use super::read_mark;
    use super::subject;
    use super::write;
    use super::write_mark;

    #[rstest]
    #[case::empty(&[])]
    #[case::any_bytes(b".k*> \r\n\0\xff")]
    fn lines_are_read_back_from_their_subjects(#[case] key: &[u8]) {
        let one = Line {
            interface: Fingerprint::from(0xabc),
            key: key.to_vec(),
        };
        let subject = subject("a.log", &one);
        assert_eq!(line("a.log", &subject), Some(one));
        assert_eq!(line("a.lo", &subject), None);
        assert_eq!(line("a.log", &format!("{subject}.k00")), None);
    }

    #[rstest]
    #[case::never(None)]
    #[case::at_the_epoch(Some(Duration::ZERO))]
    #[case::beyond_any_clock(Some(Duration::MAX))]
    fn entries_are_read_back(#[case] expires: Option<Duration>) {
        let message = Fingerprint::from(7);
        let entry = read(3, &write(message, expires), b"text".to_vec()).unwrap();
        assert_eq!((entry.message, entry.expires), (message, expires));
    }

    fn sorted(told: &HeaderMap) -> BTreeMap<String, String> {
        let headers = told.iter();
        headers
            .map(|(name, values)| (name.to_string(), values[0].to_string()))
            .collect()
    }

    #[test]
    fn the_layout_stays_as_it_is() {
        let line = Line {
            interface: Fingerprint::from(0xabc),
            key: b"key".to_vec(),
        };
        let mark = Mark {
            channel: ChannelId::from_bytes([0xab; 16]),
            owner: Owner(0xcd),
            newest: Some(12),
        };
        assert_eq!(read_mark(&write_mark(&mark)), Ok(mark));
        let first = Mark {
            newest: None,
            ..mark
        };
        assert_eq!(read_mark(&write_mark(&first)), Ok(first));
        assert_debug_snapshot!((
            subject("teatro.log.shop", &line),
            sorted(&write(Fingerprint::from(7), Some(Duration::new(1, 5)))),
            sorted(&write_mark(&mark)),
        ));
    }
}
