// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    hint::black_box,
    process::ExitCode,
    time::{Duration, Instant},
};

const GEOMETRIES: [(usize, usize); 3] = [(4, 2), (8, 4), (12, 4)];
const SHARD_SIZES: [usize; 3] = [32, 1024, 128 * 1024];
const SAMPLES: usize = 41;
const MAX_DRIFT_PERCENT: f64 = 5.0;

fn shards(data: usize, parity: usize, size: usize) -> Vec<Vec<u8>> {
    (0..data + parity)
        .map(|shard| {
            if shard >= data {
                return vec![0; size];
            }
            (0..size)
                .map(|index| (index * 23 + (index >> 8) * 7 + shard * 11).to_le_bytes()[0])
                .collect()
        })
        .collect()
}

fn erase(shards: &[Vec<u8>], missing: &[usize]) -> Vec<Option<Vec<u8>>> {
    shards
        .iter()
        .enumerate()
        .map(|(index, shard)| (!missing.contains(&index)).then(|| shard.clone()))
        .collect()
}

fn verify_cross_version_recovery() {
    for (data, parity) in GEOMETRIES {
        let baseline = baseline::galois_8::ReedSolomon::new(data, parity).expect("baseline geometry");
        let candidate = candidate::galois_8::ReedSolomon::new(data, parity).expect("candidate geometry");
        for size in SHARD_SIZES {
            let mut baseline_shards = shards(data, parity, size);
            let mut candidate_shards = baseline_shards.clone();
            baseline.encode(&mut baseline_shards).expect("baseline encode");
            candidate.encode(&mut candidate_shards).expect("candidate encode");
            assert_eq!(
                baseline_shards, candidate_shards,
                "parity mismatch for {data}+{parity}, {size} bytes per shard"
            );

            let mixed = std::iter::once(0).chain(data..data + parity - 1).collect();
            let patterns = [vec![0], (0..parity).collect(), (data..data + parity).collect(), mixed];
            for missing in patterns {
                let mut baseline_read = erase(&candidate_shards, &missing);
                let mut candidate_read = erase(&baseline_shards, &missing);
                baseline
                    .reconstruct(&mut baseline_read)
                    .expect("read candidate with baseline");
                candidate
                    .reconstruct(&mut candidate_read)
                    .expect("read baseline with candidate");
                assert_eq!(
                    baseline_read.into_iter().collect::<Option<Vec<_>>>().as_ref(),
                    Some(&candidate_shards),
                    "baseline recovery for {data}+{parity}, {size} bytes, missing {missing:?}"
                );
                assert_eq!(
                    candidate_read.into_iter().collect::<Option<Vec<_>>>().as_ref(),
                    Some(&baseline_shards),
                    "candidate recovery for {data}+{parity}, {size} bytes, missing {missing:?}"
                );
            }
            let too_many: Vec<_> = (0..=parity).collect();
            assert!(baseline.reconstruct(&mut erase(&candidate_shards, &too_many)).is_err());
            assert!(candidate.reconstruct(&mut erase(&baseline_shards, &too_many)).is_err());
        }
    }
}

fn sample<T>(mut prepare: impl FnMut() -> T, mut run: impl FnMut(&mut T), batch: u32) -> f64 {
    let mut samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let mut total = Duration::ZERO;
        for _ in 0..batch {
            let mut input = prepare();
            let start = Instant::now();
            run(black_box(&mut input));
            total += start.elapsed();
            black_box(input);
        }
        samples.push(total.as_secs_f64() * 1e6 / f64::from(batch));
    }
    samples.sort_by(f64::total_cmp);
    samples[SAMPLES / 2]
}

fn abba(label: &str, mut baseline: impl FnMut() -> f64, mut candidate: impl FnMut() -> f64) -> bool {
    let (a1, b1, b2, a2) = (baseline(), candidate(), candidate(), baseline());
    let drift = (a2 / a1 - 1.0) * 100.0;
    let delta = ((b1 + b2) / (a1 + a2) - 1.0) * 100.0;
    println!("{label} (median us/op): A1={a1:.3} B1={b1:.3} B2={b2:.3} A2={a2:.3}, baseline drift={drift:+.2}%");
    if drift.abs() > MAX_DRIFT_PERCENT {
        eprintln!("{label}: baseline drift exceeds {MAX_DRIFT_PERCENT:.0}%; comparison inconclusive");
        return false;
    }
    println!("{label}: candidate latency change={delta:+.2}%");
    true
}

fn benchmark() -> bool {
    let (data, parity, size) = (8, 4, 128 * 1024);
    let a = baseline::galois_8::ReedSolomon::new(data, parity).expect("baseline geometry");
    let b = candidate::galois_8::ReedSolomon::new(data, parity).expect("candidate geometry");
    let input = shards(data, parity, size);
    let (mut a_input, mut b_input) = (input.clone(), input);
    let encode = abba(
        "encode 8+4 128 KiB",
        || sample(|| (), |()| a.encode(black_box(&mut a_input)).expect("baseline encode"), 32),
        || sample(|| (), |()| b.encode(black_box(&mut b_input)).expect("candidate encode"), 32),
    );
    let missing = [0, 1, data, data + 1];
    let a_fixture = erase(&b_input, &missing);
    let b_fixture = erase(&a_input, &missing);
    let recover = abba(
        "recover 8+4 128 KiB",
        || sample(|| a_fixture.clone(), |shards| a.reconstruct(shards).expect("baseline recovery"), 8),
        || sample(|| b_fixture.clone(), |shards| b.reconstruct(shards).expect("candidate recovery"), 8),
    );
    encode && recover
}

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let verify_only = match args.as_slice() {
        [] => false,
        [flag] if flag == "--verify-only" => true,
        _ => {
            eprintln!("usage: rustfs-erasure-codec-probe [--verify-only]");
            return ExitCode::from(2);
        }
    };
    verify_cross_version_recovery();
    println!("verified byte-identical parity and bidirectional cross-version recovery for 9 cases");
    if !verify_only && !benchmark() {
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    #[test]
    fn published_codec_versions_recover_each_others_shards() {
        super::verify_cross_version_recovery();
    }
}
