//! Hex-encoded binary decoding for packed query vectors.
use crate::error::Failure;

pub(crate) fn decode(hex: &str) -> Result<Vec<u8>, Failure> {
    if !hex.len().is_multiple_of(2) {
        return Err("Invalid binary hex encoding".into());
    }
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16);
            let low = (pair[1] as char).to_digit(16);
            high.zip(low)
                .map(|(h, l)| (h * 16 + l) as u8)
                .ok_or_else(|| "Invalid binary hex encoding".into())
        })
        .collect()
}
