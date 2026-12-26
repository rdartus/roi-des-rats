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
}
