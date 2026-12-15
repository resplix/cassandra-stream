//! Size-targeted "Resplix Commerce Ledger" CQL `UNLOGGED BATCH` generator for Cassandra testing.

use std::fmt::Write as _;
use std::str::FromStr;

use anyhow::Result;

/// Row shape profile used when emitting synthetic chaotic CQL data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DatasetProfile {
    #[default]
    Ledger,
    WideBlob,
    Skewed,
}

impl FromStr for DatasetProfile {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ledger" => Ok(Self::Ledger),
            "wide" | "wide-blob" | "wide-partition" => Ok(Self::WideBlob),
            "skew" | "skewed" => Ok(Self::Skewed),
            other => anyhow::bail!("unknown dataset profile '{other}' (expected ledger|wide|skewed)"),
        }
    }
}

/// Parses human byte sizes such as `16MB`, `2GiB`, `512K`, or plain integer byte counts.
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    anyhow::ensure!(!trimmed.is_empty(), "size string cannot be empty");
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split_idx);
    let value: u64 = num_part
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid numeric prefix in size '{raw}'"))?;
    let unit = unit_part.trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" => 1_000,
        "KI" | "KIB" => 1_024,
        "M" | "MB" => 1_000_000,
        "MI" | "MIB" => 1_048_576,
        "G" | "GB" => 1_000_000_000,
        "GI" | "GIB" => 1_073_741_824,
        "T" | "TB" => 1_000_000_000_000,
        "TI" | "TIB" => 1_099_511_627_776,
        _ => anyhow::bail!("unknown byte suffix '{unit_part}' in '{raw}'"),
    };
    value
        .checked_mul(mult)
        .ok_or_else(|| anyhow::anyhow!("byte size '{raw}' overflows u64"))
}

struct CqlOrderRow {
    order_id: i64,
    customer_id: String,
    status: &'static str,
    amount_cents: i64,
    currency: &'static str,
    note: Option<&'static str>,
    payload: Vec<u8>,
}

fn generate_order_at(seed: u64, seq: usize, profile: DatasetProfile) -> CqlOrderRow {
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote 'test' / newline\nentry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];
    let state = splitmix64(seed ^ (seq as u64).wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let customer_num = match profile {
        DatasetProfile::Skewed => {
            if seq % 4 < 3 {
                0
            } else {
                (state % 64) + 1
            }
        }
        _ => {
            if seq % 5 < 2 {
                0
            } else {
                (state % 64) + 1
            }
        }
    };
    let status = statuses[(state as usize) % statuses.len()];
    let currency = currencies[((state >> 8) as usize) % currencies.len()];
    let note = notes[((state >> 16) as usize) % notes.len()];
    let amount_cents = match seq % 7 {
        0 => 0,
        1 => -((state % 50_000) as i64 + 1),
        _ => (state % 10_000_000) as i64 + 100,
    };
    let blob_len = match profile {
        DatasetProfile::WideBlob => {
            if seq % 8 == 0 {
                32_768
            } else {
                4_096
            }
        }
        _ => {
            if seq % 13 == 0 {
                4_096
            } else {
                24
            }
        }
    };
    CqlOrderRow {
        order_id: seq as i64 + 1,
        customer_id: format!("cust-{customer_num:03}"),
        status,
        amount_cents,
        currency,
        note,
        payload: vec![((state >> 24) & 0xFF) as u8; blob_len],
    }
}

fn estimate_row_bytes(row: &CqlOrderRow) -> u64 {
    32 + row.customer_id.len() as u64
        + row.status.len() as u64
        + row.currency.len() as u64
        + row.note.map_or(0, str::len) as u64
        + row.payload.len() as u64
}

/// Renders CQL DDL and `UNLOGGED BATCH` inserts sized to reach at least `target_bytes`.
/// Returns `(cql_script, rows_generated, approx_bytes)`.
pub fn render_seed_cql_for_bytes(
    keyspace: &str,
    table: &str,
    seed: u64,
    target_bytes: u64,
    cdc: bool,
    profile: DatasetProfile,
) -> (String, usize, u64) {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};"
    );
    let cdc_clause = if cdc { " WITH cdc = true" } else { "" };
    let _ = writeln!(
        out,
        "CREATE TABLE IF NOT EXISTS {keyspace}.{table} (order_id bigint PRIMARY KEY, customer_id text, status text, amount_cents bigint, currency text, note text, payload blob){cdc_clause};"
    );

    const BATCH_SIZE: usize = 32;
    let mut total_bytes = 0u64;
    let mut seq = 0usize;
    let mut in_batch = 0usize;

    while total_bytes < target_bytes {
        if in_batch == 0 {
            out.push_str("BEGIN UNLOGGED BATCH\n");
        }
        let row = generate_order_at(seed, seq, profile);
        total_bytes = total_bytes.saturating_add(estimate_row_bytes(&row));
        let note_sql = match row.note {
            Some(n) => format!("'{}'", n.replace('\'', "''")),
            None => "null".to_owned(),
        };
        let payload_hex = hex::encode(&row.payload);
        let _ = writeln!(
            out,
            "  INSERT INTO {keyspace}.{table} (order_id, customer_id, status, amount_cents, currency, note, payload) VALUES ({}, '{}', '{}', {}, '{}', {note_sql}, 0x{payload_hex});",
            row.order_id, row.customer_id, row.status, row.amount_cents, row.currency
        );
        seq += 1;
        in_batch += 1;
        if in_batch >= BATCH_SIZE {
            out.push_str("APPLY BATCH;\n");
            in_batch = 0;
        }
    }
    if in_batch > 0 {
        out.push_str("APPLY BATCH;\n");
    }

    (out, seq, total_bytes)
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_byte_sizes_and_generates_batched_cql_to_target() {
        assert_eq!(parse_byte_size("1MB").unwrap(), 1_000_000);
        assert_eq!(parse_byte_size("64KiB").unwrap(), 65_536);
        assert!(parse_byte_size("invalid").is_err());

        let (cql, rows, bytes) = render_seed_cql_for_bytes(
            "stream_fixture",
            "resplix_orders",
            42,
            64 * 1024,
            true,
            DatasetProfile::WideBlob,
        );
        assert!(bytes >= 64 * 1024);
        assert!(rows > 0);
        assert!(cql.contains("BEGIN UNLOGGED BATCH"));
        assert!(cql.contains("APPLY BATCH;"));
        assert!(cql.contains("WITH cdc = true"));
    }
}
