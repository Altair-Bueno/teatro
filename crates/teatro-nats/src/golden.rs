//! What a stream holds, as text a golden test keeps.

use async_nats::HeaderMap;
use async_nats::jetstream;

/// Every message `stream` holds under a subject starting with `prefix`,
/// oldest first: its subject, its headers by name, and its payload in hex.
/// What differs between runs reads as a name: each needle of `names` as its
/// name, and the revision a write expected, unless it expected none, as
/// `<revision>`.
///
/// A snapshot that changed means that silos of the old and the new version
/// write something else to NATS, so they may not find or understand each
/// other's records while both run.
pub(crate) async fn records(
    client: async_nats::Client,
    stream: &str,
    prefix: &str,
    names: &[(String, &str)],
) -> String {
    let mut stream = jetstream::new(client).get_stream(stream).await.unwrap();
    let last = stream.info().await.unwrap().state.last_sequence;
    let mut text = Vec::new();
    for sequence in 1..=last {
        // A sequence whose message another replaced holds none.
        let Ok(message) = stream.get_raw_message(sequence).await else {
            continue;
        };
        if !message.subject.starts_with(prefix) {
            continue;
        }
        text.push(written(
            &message.subject,
            &message.headers,
            &message.payload,
        ));
    }
    names.iter().fold(text.concat(), |text, (needle, name)| {
        text.replace(needle, name)
    })
}

/// One message as `records` lists it.
pub(crate) fn written(subject: &str, headers: &HeaderMap, payload: &[u8]) -> String {
    let mut headers: Vec<String> = headers
        .iter()
        .flat_map(|(name, values)| {
            values.iter().map(move |value| {
                let name = name.to_string();
                let expects = name == "Nats-Expected-Last-Subject-Sequence";
                let value = match value.as_str() {
                    "0" => "0",
                    _ if expects => "<revision>",
                    value => value,
                };
                format!("  {name}: {value}\n")
            })
        })
        .collect();
    headers.sort();
    let mut payload = hex::encode(payload);
    if payload.is_empty() {
        "(empty)".clone_into(&mut payload);
    }
    format!("{subject}\n{}  {payload}\n", headers.concat())
}
