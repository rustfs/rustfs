use std::{
    env,
    error::Error,
    fs::File,
    io::{BufRead, BufReader},
};
type Row = [u64; 187];
fn valid_target(r: &Row) -> bool {
    matches!(r[183], 0 | 40 | 44 | 48 | 52 | 56 | 60 | 64)
        && u64::from(r[183] != 0) == r[177]
        && r[184] <= r[177]
        && r[185] <= 1
        && r[186] <= 1
        && r[185] + r[186] <= r[184]
}
fn status(r: &Row) -> usize {
    if r[66] != 1 {
        return match r[66] {
            2 => 2,
            3 => 3,
            4 => 4,
            5 => 5,
            _ => 0,
        };
    }
    let sum = |idx: &[usize]| idx.iter().map(|&i| u128::from(r[i])).sum::<u128>();
    if r[177] > 1
        || r[179] > r[177]
        || r[180] > 1
        || (r[180] == 1 && u128::from(r[112]) != sum(&[181, 182]))
        || (r[180] == 0 && (r[181] != 0 || r[182] != 0))
    {
        return 0;
    }
    if r[154] > r[153]
        || r[153] > r[138]
        || r[156] > r[155]
        || (r[155] > 0 && r[156] == r[155])
        || sum(&[157, 158]) != u128::from(r[176])
        || r[172] + r[173] > 1
        || r[172] + r[173] > r[168]
        || (r[172] + r[173] == 1 && sum(&[169, 170, 171]) != sum(&[147, 148]))
    {
        return 0;
    }
    if [131, 132, 133, 135, 136, 137, 138, 139, 140, 145, 146, 149, 150, 151, 152]
        .iter()
        .any(|&k| r[k] > 1)
        || r[132] > r[131]
        || r[135] > r[132]
        || r[137] > r[136]
        || r[138] > r[137]
        || r[136] > r[118]
        || r[136] + r[124] > 1
        || r[139] > r[140]
        || r[140] > r[132]
        || r[119] != 0
        || r[120] != 0
        || r[91] != 0
        || (r[139] == 1 && sum(&[125, 126, 127, 128, 129, 130]) != u128::from(r[79]))
        || (r[145] == 1 && sum(&[141, 142, 143, 144]) != u128::from(r[109]))
        || (r[149] == 1 && sum(&[147, 148]) != u128::from(r[112]))
    {
        return 0;
    }
    if [106, 107, 108, 115, 116, 117, 118, 119, 120, 123, 124]
        .iter()
        .any(|&k| r[k] > 1)
        || (r[108] == 1 && (r[93] != 1 || sum(&[101, 102, 103, 104, 105]) != u128::from(r[79])))
        || (r[117] == 1 && (r[93] != 1 || sum(&[109, 110, 111, 112, 113, 114]) != u128::from(r[70])))
        || (r[108] == 0 && r[101..108].iter().any(|x| *x != 0))
        || (r[117] == 0 && r[109..117].iter().any(|x| *x != 0))
        || r[119] > r[118]
        || r[119] + r[120] + r[124] > 1
        || r[123] != r[89]
    {
        return 0;
    }
    if r[93] > 1
        || r[100] > 1
        || (r[93] == 1
            && (r[78] != 1
                || sum(&[79, 80, 82, 83]) != u128::from(r[69])
                || r[81] > r[80]
                || r[85] > r[83]
                || r[86] > r[70]
                || r[84] > 1
                || r[87] > 1
                || r[88] > 1
                || r[89] > 1
                || r[91] > 1
                || !matches!(r[90], 0 | 1 | 4)))
        || (r[100] == 1 && (r[92] == 0 || sum(&[94, 95, 96, 97]) != u128::from(r[99]) || r[98] > r[99]))
    {
        return 0;
    }
    if r[19] != 1
        || r[55] == 0
        || r[56] == 0
        || u128::from(r[42]) != sum(&[46, 47, 48, 49, 54, 57, 58])
        || u128::from(r[49]) < sum(&[50, 51, 52, 53])
        || sum(&[59, 60]) > u128::from(r[50])
        || r[61] > r[60]
        || sum(&[62, 63]) > u128::from(r[49])
        || r[65] > r[64]
        || r[64] > r[49]
        || r[78] > 1
        || (r[78] == 1
            && (sum(&[67, 68, 69, 70, 71, 62, 63]) != u128::from(r[49])
                || sum(&[73, 74, 75]) != u128::from(r[50])
                || r[76] > 1
                || r[77] > 1))
    {
        return 0;
    }
    1
}
fn distribution(label: &str, rows: &[Row]) {
    let mut sums = [0u64; 187];
    let (mut nlast, mut last_ns, mut after, mut quorum_early, mut quorum_sync) = (0, 0, 0, 0, 0);
    let mut counts = [0u64; 6];
    let mut middle = 0u64;
    let mut ingress = 0u64;
    let mut sched = [0u64; 20];
    let mut polls = std::collections::HashSet::new();
    let mut extra = [0u64; 15];
    let mut schedule = [0u64; 8];
    let mut joined = [0u64; 6];
    let mut run = [0u64; 14];
    let mut control = [0u64; 16];
    let mut waits = Vec::with_capacity(rows.len());
    let mut matched = 0u64;
    for row in rows {
        let state = status(row);
        if row[183] > 0 {
            let bucket = match row[183] {
                60 => 15,
                64 => 14,
                n => ((n - 40) / 4) as usize,
            };
            control[bucket] += 1;
            control[5] += row[184];
            control[6] += row[185];
            control[7] += row[186];
            for (i, t) in [10_000_000, 50_000_000, 100_000_000].iter().enumerate() {
                control[8 + i] += u64::from(row[178] > *t);
            }
            waits.push(row[178]);
        }
        for j in 0..3 {
            run[j] += row[177 + j];
        }
        if state == 1 && row[93] == 1 {
            for j in 0..3 {
                run[3 + j] += row[180 + j];
            }
            let off = if row[180] == 1 { 6 } else { 10 };
            for (idx, k) in [112, 65, 42, 0].iter().enumerate() {
                run[off + idx] += row[*k];
            }
        }
        if state == 1 && row[93] == 1 {
            if row[175] > 0 && polls.insert(row[175]) {
                sched[0] += 1;
                for (dst, src) in [155, 156, 157, 158, 168, 159, 160, 161].iter().enumerate() {
                    sched[dst + 1] += row[*src];
                }
                sched[9] += u64::from(row[155] > 1);
            }
            if row[172] + row[173] == 1 {
                let i = if row[159] + row[160] == 0 { 10 } else { 12 };
                sched[i] += 1;
                sched[i + 1] += row[147] + row[148];
                let j = if row[163] == 0 { 14 } else { 16 };
                sched[j] += 1;
                sched[j + 1] += row[148];
            }
            if row[138] == 1 {
                sched[18] += row[69];
                sched[19] += row[80];
            }
            if row[139] == 1 {
                extra[0] += row[79];
            }
            if row[145] == 1 {
                extra[1] += row[109];
            }
            if row[149] == 1 {
                extra[2] += row[112];
            }
            let first = if row[138] == 1 { 3 } else { 9 };
            for (slot, field) in [79, 80, 69, 70, 42, 0].iter().enumerate() {
                extra[first + slot] += row[*field];
            }
            if row[108] == 1 {
                schedule[0] += row[79];
                if row[106] == 1 && row[107] == 1 {
                    schedule[2] += 1;
                    schedule[3] += row[104];
                }
            }
            if row[117] == 1 {
                schedule[1] += row[70];
                if row[115] == 1 && row[116] == 1 {
                    schedule[4] += 1;
                    schedule[5] += row[112];
                }
            }
            if row[118] == 1 && row[119] == 0 {
                schedule[6] += 1;
            }
            if row[120] == 0 {
                schedule[7] += 1;
            }
        }
        counts[state] += 1;
        if state == 1 {
            matched += row[42];
            if row[78] == 1 {
                middle += row[49] - row[62] - row[63];
                ingress += row[50];
                if row[93] == 1 {
                    joined[0] += row[69];
                    if row[100] == 1 && row[87] == 1 {
                        joined[1] += 1;
                        joined[2] += row[70];
                        joined[3] += row[75] + row[51] + row[52] + row[53];
                        joined[4] += row[98];
                        joined[5] += row[86];
                    }
                }
            }
        }
        for (k, n) in row.iter().enumerate() {
            if (38..=43).contains(&k) && row[19] == 0 {
                continue;
            }
            if k >= 46 && state != 1 {
                continue;
            }
            if k >= 67 && row[78] != 1 {
                continue;
            }
            if k == 92 || ((79..=91).contains(&k) && row[93] == 0) {
                continue;
            }
            sums[k] += n;
        }
        let votes: u64 = row[3..=9].iter().sum();
        if row[2] >= votes && row[2] != 0 {
            nlast += 1;
            last_ns += row[2] - votes;
        }
        if row[2] > row[0] {
            after += 1;
        }
        if row[1] == 1 {
            quorum_early += row[10];
        } else {
            quorum_sync += row[10];
        }
    }
    print!(
        "{} {} {} {} {} {} {} {}",
        label,
        rows.len(),
        sums[1],
        nlast,
        last_ns,
        after,
        quorum_early,
        quorum_sync
    );
    if !waits.is_empty() {
        waits.sort_unstable();
        control[11] = waits[(waits.len() * 99).div_ceil(100) - 1];
        control[12] = waits[0];
        control[13] = waits[waits.len() - 1];
    }
    print!(" {}", sums[0]);
    for s in &sums[3..66] {
        print!(" {s}");
    }
    print!(" {matched}");
    for n in counts {
        print!(" {n}");
    }
    for n in &sums[67..79] {
        print!(" {n}");
    }
    print!(" {middle} {ingress}");
    for n in sums[79..92]
        .iter()
        .chain(&sums[93..101])
        .chain(&joined)
        .chain(&sums[101..125])
        .chain(&schedule)
        .chain(&sums[125..153])
        .chain(&extra)
        .chain(&sums[153..175])
        .chain(&sums[176..177])
        .chain(&sched)
        .chain(&run)
        .chain(&control)
    {
        print!(" {n}");
    }
    println!();
}
fn main() -> Result<(), Box<dyn Error>> {
    let mut input = BufReader::new(File::open(env::args().nth(1).ok_or("missing window")?)?);
    let mut client = Vec::new();
    while !input.fill_buf()?.is_empty() {
        let decoder = ruzstd::decoding::StreamingDecoder::new(&mut input)?;
        for line in BufReader::new(decoder).lines() {
            let line = line?;
            let mut fields = line.split('\t');
            if fields.nth(2) != Some("PUT") || fields.nth(5) != Some("") {
                continue;
            }
            if let Some(ns) = fields.nth(4) {
                client.push(ns.parse::<u64>()?);
            }
        }
    }
    if client.is_empty() {
        return Err("empty client window".into());
    }
    client.sort_unstable();
    let mut replies = std::collections::HashMap::new();
    for line in BufReader::new(File::open(env::args().nth(2).ok_or("missing server reply file")?)?).lines() {
        let a: [u64; 7] = line?
            .split_ascii_whitespace()
            .map(str::parse)
            .collect::<Result<Vec<_>, _>>()?
            .try_into()
            .map_err(|_| "reply width")?;
        if a[0] == 0 || replies.insert(a[0], a).is_some() {
            return Err("duplicate or zero reply id".into());
        }
    }
    let mut used = std::collections::HashSet::new();
    let mut rows = Vec::new();
    let mut missing = 0usize;
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.starts_with("missing") || line == "unordered" {
            missing += 1;
            continue;
        }
        let raw: [u64; 182] = line
            .split_ascii_whitespace()
            .map(str::parse)
            .collect::<Result<Vec<_>, _>>()?
            .try_into()
            .map_err(|_| "width")?;
        let mut row: Row = [0; 187];
        row[..94].copy_from_slice(&raw[..94]);
        row[101..].copy_from_slice(&raw[94..180]);
        if row[92] != 0 {
            if !used.insert(row[92]) {
                return Err("duplicate request id".into());
            }
            if let Some(a) = replies.get(&row[92]) {
                row[94..100].copy_from_slice(&a[1..]);
                row[100] = 1;
            }
        }
        if !valid_target(&row) {
            return Err("invalid admission decision".into());
        }
        if row[3..18].iter().sum::<u64>() != row[0] {
            return Err("partition".into());
        }
        if row[18] == 1 && (row[28..38].iter().sum::<u64>() != row[15] || row[22..28].iter().sum::<u64>() != row[44]) {
            return Err("nested stage partition mismatch".into());
        }
        if status(&row) == 0 || status(&row) == 4 {
            eprintln!(
                "invalid timing row={} state={} outer={} rpc={:?}",
                rows.len() + 1,
                row[66],
                row[42],
                &row[46..]
            );
        }
        rows.push(row);
    }
    rows.sort_unstable_by_key(|r| r[0]);
    let pc = |n: usize, p: usize| (n * p).div_ceil(100) - 1;
    let n = client.len();
    println!(
        "C {} {} {} {} {} {}",
        n,
        client.iter().sum::<u64>(),
        client[pc(n, 50)],
        client[pc(n, 99)],
        rows.len(),
        missing
    );
    if !rows.is_empty() {
        let k = rows.len();
        println!("P {} {}", rows[pc(k, 50)][0], rows[pc(k, 99)][0]);

        let complete: Vec<_> = rows.iter().filter(|r| status(r) == 1).collect();
        let min_out = complete.iter().map(|r| r[55]).min().unwrap_or_default();
        let min_back = complete.iter().map(|r| r[56]).min().unwrap_or_default();
        let clock_error = complete
            .iter()
            .map(|r| (r[55] + r[56] + r[50..54].iter().sum::<u64>()).abs_diff(20_000_000_000 + r[49]))
            .max()
            .unwrap_or_default();
        let count = |v: &[u64], t| v.iter().filter(|&&x| x > t).count();
        println!(
            "L {} {} {} {} {} {} {} {} {} {}",
            complete.len(),
            min_out,
            min_back,
            clock_error,
            count(&client, 100_000_000),
            count(&client, 196_000_000),
            rows.iter().filter(|r| r[0] > 100_000_000).count(),
            rows.iter().filter(|r| r[0] > 196_000_000).count(),
            rows.iter().filter(|r| r[31] > 100_000_000).count(),
            rows.iter().filter(|r| r[31] > 196_000_000).count()
        );
        distribution("M", &rows);
        distribution("X", &rows[k - k.div_ceil(100)..]);
        rows.sort_unstable_by_key(|r| r[15]);
        distribution("Y", &rows[k - k.div_ceil(100)..]);
        distribution("Z", &rows[k - 1..]);
        println!(
            "O {} {} {} {} {}",
            rows.iter().filter(|r| r[15] > 100_000_000).count(),
            rows.iter().filter(|r| r[15] > 196_000_000).count(),
            rows[pc(k, 99)][15],
            rows[(k * 999).div_ceil(1000) - 1][15],
            rows[k - 1][15]
        );
        rows.sort_unstable_by_key(|r| r[44]);
        distribution("K", &rows[k - k.div_ceil(100)..]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn limits_and_decisions_are_consistent() {
        let mut r = [0; 187];
        assert!(valid_target(&r));
        r[177] = 1;
        r[183] = 42;
        assert!(!valid_target(&r));
        r[183] = 64;
        assert!(valid_target(&r));
        r[183] = 60;
        assert!(valid_target(&r));
        r[183] = 68;
        assert!(!valid_target(&r));
        r[183] = 48;
        r[184] = 1;
        r[185] = 1;
        assert!(valid_target(&r));
        r[186] = 1;
        assert!(!valid_target(&r));
    }
    #[test]
    fn admission_and_delivery_are_independent() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 10;
        r[49] = 10;
        r[55] = 1;
        r[56] = 1;
        r[177] = 1;
        r[179] = 1;
        r[178] = 3;
        assert_eq!(status(&r), 1);
        r[177] = 0;
        assert_eq!(status(&r), 0);
        r[177] = 1;
        r[180] = 1;
        r[181] = 1;
        assert_eq!(status(&r), 0);
    }
    #[test]
    fn same_poll_and_worker_spans_are_validated() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 10;
        r[49] = 10;
        r[55] = 1;
        r[56] = 1;
        assert_eq!(status(&r), 1);
        for i in [153, 154, 156, 157, 158, 172, 173] {
            let mut bad = r;
            bad[i] = 1;
            assert_eq!(status(&bad), 0);
        }
        r[155] = 5;
        r[156] = 4;
        r[157] = 2;
        r[158] = 1;
        r[176] = 3;
        assert_eq!(status(&r), 1);
        r[156] = 5;
        assert_eq!(status(&r), 0);
    }
    #[test]
    fn early_open_and_driver_time_have_separate_bounds() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 19;
        r[49] = 19;
        r[55] = 1;
        r[56] = 1;
        r[78] = 1;
        r[69] = 12;
        r[70] = 7;
        r[79] = 10;
        r[80] = 2;
        r[93] = 1;
        r[101] = 1;
        r[102] = 4;
        r[103] = 1;
        r[104] = 3;
        r[105] = 1;
        r[108] = 1;
        r[109] = 3;
        r[110] = 1;
        r[112] = 3;
        r[117] = 1;
        r[125..131].copy_from_slice(&[1, 3, 1, 1, 3, 1]);
        r[131] = 1;
        r[132] = 1;
        r[139] = 1;
        r[140] = 1;
        r[141] = 2;
        r[143] = 1;
        r[145] = 1;
        r[147] = 1;
        r[148] = 2;
        r[149] = 1;
        assert_eq!(status(&r), 1);
        for idx in [126, 129, 138, 141, 144, 147] {
            let mut b = r;
            b[idx] += 1;
            assert_eq!(status(&b), 0);
        }
    }
    #[test]
    fn credit_and_response_intervals_cannot_compensate_each_other() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 19;
        r[49] = 19;
        r[55] = 1;
        r[56] = 1;
        r[78] = 1;
        r[69] = 12;
        r[70] = 7;
        r[79] = 10;
        r[80] = 2;
        r[93] = 1;
        r[101] = 1;
        r[102] = 4;
        r[103] = 1;
        r[104] = 3;
        r[105] = 1;
        r[108] = 1;
        r[109] = 3;
        r[110] = 1;
        r[112] = 3;
        r[117] = 1;
        assert_eq!(status(&r), 1);
        let mut bad = r;
        bad[104] += 1;
        bad[112] -= 1;
        assert_eq!(status(&bad), 0);
        let mut bad = r;
        bad[119] = 1;
        assert_eq!(status(&bad), 0);
        r[118] = 1;
        r[119] = 1;
        assert_eq!(status(&r), 0);
        r[119] = 0;
        r[136] = 1;
        r[137] = 1;
        r[138] = 1;
        assert_eq!(status(&r), 1);
        r[124] = 1;
        assert_eq!(status(&r), 0);
    }
    #[test]
    fn queued_times_and_server_stages_are_checked_per_request() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 19;
        r[49] = 19;
        r[55] = 1;
        r[56] = 1;
        r[78] = 1;
        r[69] = 12;
        r[70] = 7;
        r[79] = 1;
        r[80] = 8;
        r[81] = 4;
        r[82] = 2;
        r[83] = 1;
        r[93] = 1;
        r[92] = 1;
        r[94] = 2;
        r[95] = 3;
        r[96] = 5;
        r[97] = 1;
        r[99] = 11;
        r[100] = 1;
        assert_eq!(status(&r), 1);
        for (idx, bad) in [(81, 9), (80, 7), (85, 2), (86, 8), (97, 2), (98, 12), (92, 0), (90, 8)] {
            let mut invalid = r;
            invalid[idx] = bad;
            assert_eq!(status(&invalid), 0);
        }
    }
    #[test]
    fn transport_must_tile_header_and_body_windows() {
        let mut r = [0; 187];
        r[19] = 1;
        r[66] = 1;
        r[42] = 12;
        r[49] = 12;
        r[55] = 1;
        r[56] = 1;
        r[78] = 1;
        r[69] = 2;
        r[70] = 8;
        r[62] = 1;
        r[63] = 1;
        r[50] = 4;
        r[74] = 4;
        assert_eq!(status(&r), 1);
        r[70] += 1;
        assert_eq!(status(&r), 0);
        r[70] -= 1;
        r[74] -= 1;
        assert_eq!(status(&r), 0);
        r[74] += 1;
        r[76] = 2;
        assert_eq!(status(&r), 0);
        r[78] = 0;
        assert_eq!(status(&r), 1);
    }
    #[test]
    fn validates_every_row_even_when_errors_cancel_in_aggregate() {
        let mut a = [0; 187];
        a[19] = 1;
        a[66] = 1;
        a[42] = 10;
        a[49] = 8;
        a[55] = 1;
        a[56] = 1;
        a[57] = 1;
        a[58] = 1;
        assert_eq!(status(&a), 1);
        let mut b = a;
        b[49] = 7;
        a[49] = 9;
        assert_eq!(status(&a), 0);
        assert_eq!(status(&b), 0);
        b[49] = 8;
        b[61] = 1;
        assert_eq!(status(&b), 0);
        b[61] = 0;
        b[62] = 5;
        b[63] = 4;
        assert_eq!(status(&b), 0);
        b[66] = 2;
        assert_eq!(status(&b), 2);
    }
}
