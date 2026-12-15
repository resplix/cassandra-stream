//! Deterministic, human-readable "Resplix Commerce Ledger" CQL dataset and
//! CDC mutation generator for Apache Cassandra testing without external scripts.

/// One generated CQL ledger row covering Unicode, NULLs, escaped quotes, and skewed keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChaoticOrder {
    pub order_id: i64,
    pub customer_id: String,
    pub status: String,
    pub amount_cents: i64,
    pub currency: String,
    pub note: Option<String>,
    pub payload_hex: String,
}

/// Generates deterministic chaotic ledger rows from `seed`.
pub fn generate_orders(seed: u64, count: usize) -> Vec<ChaoticOrder> {
    let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote 'test' \\ slash — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let mut orders = Vec::with_capacity(count);
    for idx in 0..count {
        state = splitmix64(state);
        let customer_num = if idx % 5 < 2 { 0 } else { (state % 64) + 1 };
        let status = statuses[(state as usize) % statuses.len()].to_owned();
        let currency = currencies[((state >> 8) as usize) % currencies.len()].to_owned();
        let note = notes[((state >> 16) as usize) % notes.len()].map(str::to_owned);
        let amount_cents = match idx % 7 {
            0 => 0,
            1 => -((state % 50_000) as i64 + 1),
            _ => (state % 10_000_000) as i64 + 100,
        };
        let byte_len = if idx % 13 == 0 { 2048 } else { 16 };
        let fill = ((state >> 24) & 0xFF) as u8;
        let payload_hex = hex::encode(vec![fill; byte_len]);

        orders.push(ChaoticOrder {
            order_id: idx as i64 + 1,
            customer_id: format!("cust-{customer_num:03}"),
            status,
            amount_cents,
            currency,
            note,
            payload_hex,
        });
    }
    orders
}

/// Renders CQL DDL + INSERT statements for `keyspace.table`.
pub fn render_seed_cql(keyspace: &str, table: &str, seed: u64, count: usize, cdc: bool) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = {{'class':'SimpleStrategy','replication_factor':1}};\n"
    ));
    let cdc_clause = if cdc {
        " WITH cdc = true AND compression = {'enabled':'false'}"
    } else {
        " WITH compression = {'enabled':'false'}"
    };
    out.push_str(&format!(
        "CREATE TABLE IF NOT EXISTS {keyspace}.{table} (order_id bigint PRIMARY KEY, customer_id text, status text, amount_cents bigint, currency text, note text, payload blob){cdc_clause};\n"
    ));

    for row in generate_orders(seed, count) {
        let note_sql = match &row.note {
            Some(text) => format!("'{}'", escape_cql(text)),
            None => "null".to_owned(),
        };
        out.push_str(&format!(
            "INSERT INTO {keyspace}.{table} (order_id, customer_id, status, amount_cents, currency, note, payload) VALUES ({}, '{}', '{}', {}, '{}', {}, 0x{});\n",
            row.order_id,
            escape_cql(&row.customer_id),
            escape_cql(&row.status),
            row.amount_cents,
            escape_cql(&row.currency),
            note_sql,
            row.payload_hex,
        ));
    }
    out
}

/// Renders a deterministic CQL stream of INSERT/UPDATE/DELETE mutations to exercise CommitLog CDC.
pub fn render_cdc_mutations_cql(
    keyspace: &str,
    table: &str,
    base_count: usize,
    seed: u64,
    rounds: usize,
) -> String {
    let mut out = String::new();
    let mut state = seed ^ 0xD1B5_4A32_D192_ED03;
    let mut next_id = base_count as i64 + 10_000;
    for step in 0..rounds {
        state = splitmix64(state);
        match step % 3 {
            0 => {
                out.push_str(&format!(
                    "INSERT INTO {keyspace}.{table} (order_id, customer_id, status, amount_cents, currency, note, payload) VALUES ({next_id}, 'cust-cdc', 'PENDING', {}, 'USD', 'CDC insert #{} — café 🚀', 0xabababab);\n",
                    (state % 50_000) + 1,
                    step,
                ));
                next_id += 1;
            }
            1 if base_count > 0 => {
                let target_id = ((state % base_count as u64) as i64) + 1;
                out.push_str(&format!(
                    "UPDATE {keyspace}.{table} SET status = 'SETTLED', note = 'CDC updated #{}' WHERE order_id = {target_id};\n",
                    step
                ));
            }
            _ if next_id > base_count as i64 + 10_000 => {
                let del_id = next_id - 1;
                out.push_str(&format!(
                    "DELETE FROM {keyspace}.{table} WHERE order_id = {del_id};\n"
                ));
            }
            _ => {}
        }
    }
    out
}

fn escape_cql(input: &str) -> String {
    input.replace('\'', "''")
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
    fn generates_deterministic_chaotic_cql_orders() {
        let a = generate_orders(42, 32);
        let b = generate_orders(42, 32);
        assert_eq!(a, b);
        assert_ne!(a, generate_orders(43, 32));
        assert!(a.iter().any(|row| row.note.is_none()));
        assert!(a.iter().any(|row| row.amount_cents <= 0));
        let cql = render_seed_cql("stream_fixture", "resplix_orders", 42, 16, true);
        assert!(cql.contains("WITH cdc = true"));
        assert!(cql.contains("Quote ''test''"));
        let cdc = render_cdc_mutations_cql("stream_fixture", "resplix_orders", 16, 7, 6);
        assert!(cdc.contains("UPDATE stream_fixture.resplix_orders"));
    }
}
