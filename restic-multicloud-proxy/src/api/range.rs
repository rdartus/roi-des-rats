use thiserror::Error;
use crate::storage::ByteRange;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RangeError {
    #[error("invalid Range header syntax")]
    InvalidSyntax,
    #[error("requested range is not satisfiable")]
    Unsatisfiable,
}

pub fn parse_range_header(header: &str, total_size: u64) -> Result<ByteRange, RangeError> {
    let spec = header.trim().strip_prefix("bytes=").ok_or(RangeError::InvalidSyntax)?.trim();
    if spec.is_empty() || spec.contains(',') { return Err(RangeError::InvalidSyntax); }
    let (s_str, e_str) = spec.split_once('-').ok_or(RangeError::InvalidSyntax)?;
    let (s_str, e_str) = (s_str.trim(), e_str.trim());
    if total_size == 0 { return Err(RangeError::Unsatisfiable); }

    if s_str.is_empty() {
        if e_str.is_empty() { return Err(RangeError::InvalidSyntax); }
        let suffix: u64 = e_str.parse().map_err(|_| RangeError::InvalidSyntax)?;
        if suffix == 0 { return Err(RangeError::Unsatisfiable); }
        return Ok(ByteRange { start: total_size.saturating_sub(suffix), end: total_size - 1 });
    }

    let start: u64 = s_str.parse().map_err(|_| RangeError::InvalidSyntax)?;
    if start >= total_size { return Err(RangeError::Unsatisfiable); }
    let end = if e_str.is_empty() {
        total_size - 1
    } else {
        let parsed: u64 = e_str.parse().map_err(|_| RangeError::InvalidSyntax)?;
        if parsed < start { return Err(RangeError::Unsatisfiable); }
        parsed.min(total_size - 1)
    };
    Ok(ByteRange { start, end })
}

pub fn content_range_header(range: ByteRange, total_size: u64) -> String {
    format!("bytes {}-{}/{}", range.start, range.end, total_size)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardSlice {
    pub shard_index: usize,
    pub local_start: u64,
    pub local_end: u64,
}

impl ShardSlice {
    pub fn len(self) -> u64 { self.local_end - self.local_start + 1 }
    pub fn is_empty(self) -> bool { false }
}

pub fn map_range_to_shards(range: ByteRange, shard_size: u64, rs_k: usize) -> Result<Vec<ShardSlice>, RangeError> {
    if shard_size == 0 || rs_k == 0 || range.end < range.start {
        return Err(RangeError::Unsatisfiable);
    }
    let i_first = usize::try_from(range.start / shard_size).map_err(|_| RangeError::Unsatisfiable)?;
    let i_last = usize::try_from(range.end / shard_size).map_err(|_| RangeError::Unsatisfiable)?;
    if i_last >= rs_k {
        return Err(RangeError::Unsatisfiable);
    }
    let mut slices = Vec::with_capacity(i_last - i_first + 1);
    for i in i_first..=i_last {
        let local_start = if i == i_first { range.start % shard_size } else { 0 };
        let local_end = if i == i_last { range.end % shard_size } else { shard_size - 1 };
        slices.push(ShardSlice { shard_index: i, local_start, local_end });
    }
    Ok(slices)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_open_and_suffix_ranges() {
        let r = parse_range_header("bytes=10-19", 100).unwrap();
        assert_eq!(r, ByteRange { start: 10, end: 19 });
        assert_eq!(r.len(), 10);
        assert_eq!(content_range_header(r, 100), "bytes 10-19/100");
        assert_eq!(parse_range_header("bytes=50-", 100).unwrap(), ByteRange { start: 50, end: 99 });
        assert_eq!(parse_range_header("bytes=-512", 4096).unwrap(), ByteRange { start: 3584, end: 4095 });
        assert_eq!(parse_range_header("bytes=-5000", 1024).unwrap(), ByteRange { start: 0, end: 1023 });
        assert_eq!(parse_range_header("bytes=90-500", 100).unwrap(), ByteRange { start: 90, end: 99 });
    }

    #[test]
    fn rejects_invalid_and_unsatisfiable_ranges() {
        assert_eq!(parse_range_header("bytes=100-110", 100), Err(RangeError::Unsatisfiable));
        assert_eq!(parse_range_header("bytes=50-40", 100), Err(RangeError::Unsatisfiable));
        assert_eq!(parse_range_header("bytes=-0", 100), Err(RangeError::Unsatisfiable));
        assert_eq!(parse_range_header("bytes=0-0", 0), Err(RangeError::Unsatisfiable));
        assert_eq!(parse_range_header("items=0-10", 100), Err(RangeError::InvalidSyntax));
        assert_eq!(parse_range_header("bytes=0-10,20-30", 100), Err(RangeError::InvalidSyntax));
        assert_eq!(parse_range_header("bytes=-", 100), Err(RangeError::InvalidSyntax));
    }

    #[test]
    fn maps_suffix_range_across_padded_tail_shards() {
        // S = 2001, k = 4 -> raw ceil(2001/4) = 501, even shard_size = 502 (k-1 has 7 bytes padding)
        let total = 2001u64;
        let shard_size = 502u64;
        let r = parse_range_header("bytes=-512", total).unwrap();
        assert_eq!(r, ByteRange { start: 1489, end: 2000 });
        let slices = map_range_to_shards(r, shard_size, 4).unwrap();
        assert_eq!(slices, vec![
            ShardSlice { shard_index: 2, local_start: 485, local_end: 501 },
            ShardSlice { shard_index: 3, local_start: 0, local_end: 494 },
        ]);
        let total_len: u64 = slices.iter().map(|s| s.len()).sum();
        assert_eq!(total_len, 512);
    }

    #[test]
    fn maps_single_full_and_multi_shard_ranges_and_rejects_invalid() {
        // Single shard
        assert_eq!(
            map_range_to_shards(ByteRange { start: 510, end: 520 }, 502, 4).unwrap(),
            vec![ShardSlice { shard_index: 1, local_start: 8, local_end: 18 }]
        );
        // Full range spanning all 4 shards
        assert_eq!(
            map_range_to_shards(ByteRange { start: 0, end: 2000 }, 502, 4).unwrap(),
            vec![
                ShardSlice { shard_index: 0, local_start: 0, local_end: 501 },
                ShardSlice { shard_index: 1, local_start: 0, local_end: 501 },
                ShardSlice { shard_index: 2, local_start: 0, local_end: 501 },
                ShardSlice { shard_index: 3, local_start: 0, local_end: 494 },
            ]
        );
        // Multi-shard spanning 3 shards
        assert_eq!(
            map_range_to_shards(ByteRange { start: 100, end: 1100 }, 502, 4).unwrap(),
            vec![
                ShardSlice { shard_index: 0, local_start: 100, local_end: 501 },
                ShardSlice { shard_index: 1, local_start: 0, local_end: 501 },
                ShardSlice { shard_index: 2, local_start: 0, local_end: 96 },
            ]
        );
        // Errors
        assert_eq!(map_range_to_shards(ByteRange { start: 0, end: 10 }, 0, 4), Err(RangeError::Unsatisfiable));
        assert_eq!(map_range_to_shards(ByteRange { start: 0, end: 10 }, 502, 0), Err(RangeError::Unsatisfiable));
        assert_eq!(map_range_to_shards(ByteRange { start: 0, end: 2008 }, 502, 4), Err(RangeError::Unsatisfiable));
    }
}
