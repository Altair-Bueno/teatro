//! Raw channel cost of each binding's [`Channels`](teatro_silo::Channels),
//! and of other channel crates behind the same trait.

use teatro_bench::BenchConfig;
use teatro_bench::adapters::AsyncChannel;
use teatro_bench::adapters::Emulated;
use teatro_bench::adapters::Loole;
use teatro_bench::bench_channels;
use teatro_tokio::TokioChannels;

teatro_bench::use_jemalloc!();

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    bench_channels::<TokioChannels>(&mut criterion, "tokio", &config);
    bench_channels::<Emulated<AsyncChannel>>(
        &mut criterion,
        "async_channel_emulated_reserve",
        &config,
    );
    bench_channels::<Emulated<Loole>>(&mut criterion, "loole_emulated_reserve", &config);
    criterion.final_summary();
}
