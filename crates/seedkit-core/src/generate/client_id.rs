//! Deterministic fixture IDs. Never use wall time or an OS random source.
use super::value::Value;
use crate::schema::types::ClientId;
use chrono::NaiveDateTime;
use rand::Rng;

pub(super) fn generate(id: ClientId, rng: &mut impl Rng, base_time: NaiveDateTime) -> Value {
    const BASE36: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    const NANO: &[u8] = b"_-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    const CROCKFORD: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let millis = base_time.and_utc().timestamp_millis().max(0) as u64;
    let mut sample = |alphabet: &[u8]| alphabet[rng.random_range(0..alphabet.len())] as char;
    let text: String = match id {
        ClientId::Uuid => {
            return Value::Uuid(uuid::Builder::from_random_bytes(rng.random()).into_uuid())
        }
        ClientId::UuidV7 => {
            let mut bytes: [u8; 16] = rng.random();
            bytes[..6].copy_from_slice(&millis.to_be_bytes()[2..]);
            bytes[6] = (bytes[6] & 0x0f) | 0x70;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            return Value::Uuid(uuid::Uuid::from_bytes(bytes));
        }
        ClientId::Ulid => {
            let bits = ((millis as u128) << 80) | (rng.random::<u128>() >> 48);
            (0..26)
                .rev()
                .map(|i| CROCKFORD[((bits >> (5 * i)) & 31) as usize] as char)
                .collect()
        }
        ClientId::Cuid => {
            let time = (0..8)
                .rev()
                .map(|i| BASE36[(millis / 36_u64.pow(i) % 36) as usize] as char);
            std::iter::once('c')
                .chain(time)
                .chain((0..16).map(|_| sample(BASE36)))
                .collect()
        }
        ClientId::Cuid2 => std::iter::once(sample(&BASE36[10..]))
            .chain((0..23).map(|_| sample(BASE36)))
            .collect(),
        ClientId::Nanoid(length) => (0..length).map(|_| sample(NANO)).collect(),
    };
    Value::String(text.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, SeedableRng};

    #[test]
    fn formats_and_replays_client_ids() {
        let time = chrono::DateTime::from_timestamp_millis(1_735_689_600_000)
            .unwrap()
            .naive_utc();
        for (kind, pattern) in [
            (ClientId::Cuid, "^cm5d4ruo0[a-z0-9]{16}$"),
            (ClientId::Cuid2, "^[a-z][a-z0-9]{23}$"),
            (
                ClientId::Uuid,
                "^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$",
            ),
            (
                ClientId::UuidV7,
                "^01941f29-7c00-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$",
            ),
            (ClientId::Ulid, "^01JGFJJZ00[0-9A-HJKMNP-TV-Z]{16}$"),
            (ClientId::Nanoid(10), "^[a-zA-Z0-9_-]{10}$"),
        ] {
            let sample = |seed| generate(kind, &mut StdRng::seed_from_u64(seed), time).to_string();
            let id = sample(42);
            assert!(
                regex::Regex::new(pattern).unwrap().is_match(&id),
                "{kind:?} {id}"
            );
            assert_eq!(id, sample(42));
            assert_ne!(id, sample(43));
        }
    }
}
