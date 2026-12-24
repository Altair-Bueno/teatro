//! Encoding of messages and frames with the postcard codec, and the
//! builders of frames.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::hint::black_box;
use core::time::Duration;

use criterion::Criterion;
use criterion::Throughput;
use serde::Deserialize;
use serde::Serialize;
use teatro::CallError;
use teatro::Message;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro_bench::BenchConfig;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_silo::SiloConfig;
use teatro_silo::encode_growing;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.codec.blob", reply = ())]
struct Blob(Vec<u8>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.codec.small", reply = u32)]
struct Small {
    by: u32,
}

type Wire = Frame<Vec<u8>, u8>;

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|n| u8::try_from(n % 251).unwrap()).collect()
}

fn header() -> Header {
    Header {
        interface: Fingerprint::interface::<TallyApi>(),
        version: 1,
        message: Fingerprint::message::<Blob>(),
        kind: Kind::Call(9),
        ttl: Some(Duration::from_secs(30)),
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    }
}

#[teatro::interface(name = "bench.codec.tally", version = 1, key = u32, placement = teatro::Anywhere)]
trait TallyApi {
    #[accepts]
    fn blob(_: Blob);
}

fn frame_of(key: &[u8], len: usize) -> Wire {
    let message = Blob(payload(len));
    let mut buf = vec![0; len + 16];
    let written = Encode::<Blob>::encode(&Postcard, &message, &mut buf).unwrap();
    buf.truncate(written);
    Frame {
        header: header(),
        key: key.to_vec(),
        payload: buf,
        continuation: None,
        peer: None,
        id: None,
    }
}

fn codec(criterion: &mut Criterion, config: &BenchConfig) {
    let first = SiloConfig::default().encode_buffer_len;
    let limit = ClusterConfig::default().frame_limit;
    let mut group = criterion.benchmark_group("codec/postcard");
    group.throughput(Throughput::Elements(1));
    group.bench_function("fingerprint_message", |bencher| {
        bencher.iter(|| black_box(Fingerprint::message::<Blob>()));
    });
    group.bench_function("fingerprint_interface", |bencher| {
        bencher.iter(|| black_box(Fingerprint::interface::<TallyApi>()));
    });
    let small = Small { by: 3 };
    let mut buf = [0; 32];
    group.bench_function("encode/small_struct", |bencher| {
        bencher.iter(|| Encode::<Small>::encode(&Postcard, black_box(&small), &mut buf).unwrap());
    });
    let written = Encode::<Small>::encode(&Postcard, &small, &mut buf).unwrap();
    group.bench_function("decode/small_struct", |bencher| {
        bencher.iter(|| {
            let decoded: Small = Decode::decode(&Postcard, black_box(&buf[..written])).unwrap();
            assert_eq!(decoded, small);
        });
    });
    group.bench_function("encode/key", |bencher| {
        bencher.iter(|| Encode::<u32>::encode(&Postcard, black_box(&7), &mut buf).unwrap());
    });
    for &len in &config.payloads {
        let message = Blob(payload(len));
        let mut buf = vec![0; len + 16];
        group.throughput(Throughput::Bytes(u64::try_from(len).unwrap()));
        group.bench_function(format!("encode/blob_{len}_bytes"), |bencher| {
            bencher
                .iter(|| Encode::<Blob>::encode(&Postcard, black_box(&message), &mut buf).unwrap());
        });
        group.bench_function(format!("encode_growing/blob_{len}_bytes"), |bencher| {
            bencher.iter(|| {
                let bytes = encode_growing(first, limit, |buf| {
                    Encode::<Blob>::encode(&Postcard, black_box(&message), buf)
                })
                .unwrap();
                assert!(bytes.len() > len);
                bytes
            });
        });
        let written = Encode::<Blob>::encode(&Postcard, &message, &mut buf).unwrap();
        group.bench_function(format!("decode/blob_{len}_bytes"), |bencher| {
            bencher.iter(|| {
                let decoded: Blob = Decode::decode(&Postcard, black_box(&buf[..written])).unwrap();
                assert_eq!(decoded.0.len(), len);
                decoded
            });
        });
        group.bench_function(format!("frame/build_call_{len}_bytes"), |bencher| {
            bencher.iter(|| frame_of(black_box(&[7]), len));
        });
        let frame = frame_of(&[7], len);
        let mut wire = vec![0; len + 128];
        group.bench_function(format!("frame/encode_{len}_bytes"), |bencher| {
            bencher
                .iter(|| Encode::<Wire>::encode(&Postcard, black_box(&frame), &mut wire).unwrap());
        });
        let written = Encode::<Wire>::encode(&Postcard, &frame, &mut wire).unwrap();
        group.bench_function(format!("frame/decode_{len}_bytes"), |bencher| {
            bencher.iter(|| {
                let decoded: Wire = Decode::decode(&Postcard, black_box(&wire[..written])).unwrap();
                assert_eq!(decoded.payload.len(), frame.payload.len());
                decoded
            });
        });
    }
    group.throughput(Throughput::Elements(1));
    let frame = frame_of(&[7], 32);
    group.bench_function("frame/no_reply", |bencher| {
        bencher.iter(|| Wire::no_reply(black_box(frame.header), 9, CallError::NoReply, Vec::new()));
    });
    group.bench_function("frame/moved", |bencher| {
        bencher.iter(|| Wire::moved(black_box(frame.header), vec![7], Vec::new(), 2));
    });
    group.finish();
}

teatro_bench::use_jemalloc!();

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    codec(&mut criterion, &config);
    criterion.final_summary();
}
