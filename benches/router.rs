use fluxer_music::commands;
use std::{hint::black_box, time::Instant};
fn main() {
    let events = [
        "!play Музыка для учёбы",
        "!play https://soundcloud.com/artist/track",
        "!skip",
        "ordinary message",
        "!volume 80",
        "!queue",
    ];
    let batches = 1000;
    let batch = 10000;
    let mut latency = Vec::with_capacity(batches);
    let total = Instant::now();
    for _ in 0..batches {
        let start = Instant::now();
        for n in 0..batch {
            black_box(commands::parse(black_box(events[n % events.len()]), "!"));
        }
        latency.push(start.elapsed().as_nanos() as f64 / batch as f64);
    }
    let elapsed = total.elapsed();
    latency.sort_by(f64::total_cmp);
    println!(
        "command parser only: {} events, {:.0} events/s; batch ns/event p50={:.1} p95={:.1} p99={:.1}",
        batches * batch,
        (batches * batch) as f64 / elapsed.as_secs_f64(),
        latency[500],
        latency[950],
        latency[990]
    );
    black_box(commands::HELP);
}
