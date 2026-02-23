use uuid::Uuid;

use crate::{
    backend::ShardingSchema,
    config::{DataType, ShardedTable},
    net::{
        messages::{Format, FromDataType, ParameterWithFormat, Vector},
        vector::str_to_vector,
    },
};

// pub mod context;
#[cfg(test)]
pub mod benchmark_simd;
pub mod context;
pub mod context_builder;
pub mod distance_simd_rust;
pub mod error;
pub mod ffi;
pub mod hasher;
pub mod list;
pub mod mapping;
pub mod operator;
pub mod range;
pub mod schema;
pub mod tables;
#[cfg(test)]
pub mod test;
pub mod value;
pub mod vector;

pub use context::*;
pub use context_builder::*;
pub use error::Error;
pub use hasher::Hasher;
pub use operator::*;
pub use schema::SchemaSharder;
pub use tables::*;
pub use value::*;
pub use vector::{Centroids, Distance};

use super::parser::Shard;
pub use list::{ListShards, Lists};
pub use mapping::Mapping;
pub use range::Ranges;

/// Hash `BIGINT`.
pub fn bigint(id: i64) -> u64 {
    unsafe { ffi::hash_combine64(0, ffi::hashint8extended(id)) }
}

/// Hash UUID.
pub fn uuid(uuid: Uuid) -> u64 {
    unsafe {
        ffi::hash_combine64(
            0,
            ffi::hash_bytes_extended(uuid.as_bytes().as_ptr(), uuid.as_bytes().len() as i64),
        )
    }
}

/// Hash UUID V7 using only the random portion (bytes 8-15 / rand_b).
/// This gives even distribution by excluding the timestamp prefix.
pub fn uuid_v7(uuid: Uuid) -> u64 {
    let rand_b = &uuid.as_bytes()[8..16];
    unsafe {
        ffi::hash_combine64(
            0,
            ffi::hash_bytes_extended(rand_b.as_ptr(), rand_b.len() as i64),
        )
    }
}

/// Hash VARCHAR.
pub fn varchar(s: &[u8]) -> u64 {
    unsafe { ffi::hash_combine64(0, ffi::hash_bytes_extended(s.as_ptr(), s.len() as i64)) }
}

/// Shard a string value, parsing out a BIGINT, UUID, or vector.
///
/// TODO: This is really not great, we should pass in the type oid
/// from RowDescription in here to avoid guessing.
pub(crate) fn shard_str(
    value: &str,
    schema: &ShardingSchema,
    centroids: &Vec<Vector>,
    centroid_probes: usize,
) -> Shard {
    let data_type = if value.starts_with('[') && value.ends_with(']') {
        DataType::Vector
    } else if value.parse::<i64>().is_ok() {
        DataType::Bigint
    } else if let Ok(uuid) = value.parse::<Uuid>() {
        if uuid.get_version_num() == 7 {
            DataType::UuidV7
        } else {
            DataType::Uuid
        }
    } else {
        DataType::Varchar
    };
    shard_value(value, &data_type, schema.shards, centroids, centroid_probes)
}

/// Shard a value that's coming out of the query text directly.
pub(crate) fn shard_value(
    value: &str,
    data_type: &DataType,
    shards: usize,
    centroids: &Vec<Vector>,
    centroid_probes: usize,
) -> Shard {
    match data_type {
        DataType::Bigint => value
            .parse()
            .map(|v| bigint(v) as usize % shards)
            .ok()
            .map(Shard::Direct)
            .unwrap_or(Shard::All),
        DataType::Uuid => value
            .parse()
            .map(|v| uuid(v) as usize % shards)
            .ok()
            .map(Shard::Direct)
            .unwrap_or(Shard::All),
        DataType::UuidV7 => value
            .parse()
            .map(|v| uuid_v7(v) as usize % shards)
            .ok()
            .map(Shard::Direct)
            .unwrap_or(Shard::All),
        DataType::Vector => str_to_vector(value)
            .ok()
            .map(|v| {
                Centroids::from(centroids)
                    .shard(&v, shards, centroid_probes)
                    .into()
            })
            .unwrap_or(Shard::All),
        DataType::Varchar => Shard::Direct(varchar(value.as_bytes()) as usize % shards),
    }
}

pub(crate) fn shard_binary(
    bytes: &[u8],
    data_type: &DataType,
    shards: usize,
    centroids: &Vec<Vector>,
    centroid_probes: usize,
) -> Shard {
    match data_type {
        DataType::Bigint => i64::decode(bytes, Format::Binary)
            .ok()
            .map(|i| Shard::new_direct(bigint(i) as usize % shards))
            .unwrap_or(Shard::All),
        DataType::Uuid => Uuid::decode(bytes, Format::Binary)
            .ok()
            .map(|u| Shard::new_direct(uuid(u) as usize % shards))
            .unwrap_or(Shard::All),
        DataType::UuidV7 => Uuid::decode(bytes, Format::Binary)
            .ok()
            .map(|u| Shard::new_direct(uuid_v7(u) as usize % shards))
            .unwrap_or(Shard::All),
        DataType::Vector => Vector::decode(bytes, Format::Binary)
            .ok()
            .map(|v| {
                Centroids::from(centroids)
                    .shard(&v, shards, centroid_probes)
                    .into()
            })
            .unwrap_or(Shard::All),
        DataType::Varchar => Shard::Direct(varchar(bytes) as usize % shards),
    }
}

/// Shard query parameter.
pub fn shard_param(value: &ParameterWithFormat, table: &ShardedTable, shards: usize) -> Shard {
    match value.format() {
        Format::Binary => shard_binary(
            value.data(),
            &table.data_type,
            shards,
            &table.centroids,
            table.centroid_probes,
        ),
        Format::Text => value
            .text()
            .map(|v| {
                shard_value(
                    v,
                    &table.data_type,
                    shards,
                    &table.centroids,
                    table.centroid_probes,
                )
            })
            .unwrap_or(Shard::All),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_uuid_v7_hash_uses_rand_b_only() {
        // Two V7 UUIDs with SAME rand_b (bytes 8-15) but DIFFERENT timestamps
        // must produce the SAME hash
        let uuid1 = Uuid::parse_str("018e3a5f-1234-7abc-8def-112233445566").unwrap();
        let uuid2 = Uuid::parse_str("aaaaaaaa-bbbb-7abc-8def-112233445566").unwrap();
        // bytes 8-15 are identical: 8d ef 11 22 33 44 55 66
        assert_eq!(uuid_v7(uuid1), uuid_v7(uuid2));
    }

    #[test]
    fn test_uuid_v7_hash_differs_from_uuid_hash() {
        let v7 = Uuid::parse_str("018e3a5f-1234-7abc-8def-112233445566").unwrap();
        assert_ne!(uuid_v7(v7), uuid(v7));
    }

    #[test]
    fn test_uuid_v7_distribution() {
        let shards = 8;
        let n = 10_000;
        let mut counts = vec![0usize; shards];
        for _ in 0..n {
            let uuid = Uuid::now_v7();
            let shard = uuid_v7(uuid) as usize % shards;
            counts[shard] += 1;
        }
        let expected = n / shards; // 1250
        for (i, count) in counts.iter().enumerate() {
            assert!(
                *count > expected * 70 / 100 && *count < expected * 130 / 100,
                "shard {} has {} entries, expected ~{} (±30%)",
                i,
                count,
                expected
            );
        }
    }

    #[test]
    fn test_uuid_v7_text_binary_same_shard() {
        let uuid_str = "018e3a5f-1234-7abc-8def-112233445566";
        let uuid_bytes = Uuid::parse_str(uuid_str).unwrap();
        let uuid_raw = uuid_bytes.as_bytes().to_vec();
        let text_shard = shard_value(uuid_str, &DataType::UuidV7, 4, &vec![], 0);
        let binary_shard = shard_binary(&uuid_raw, &DataType::UuidV7, 4, &vec![], 0);
        assert_eq!(text_shard, binary_shard);
    }

    #[test]
    fn test_uuid_v7_nil_uuid() {
        let nil = Uuid::nil();
        let hash = uuid_v7(nil);
        assert_eq!(hash, uuid_v7(nil)); // Deterministic
    }
}
