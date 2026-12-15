//! Lowercase hexadecimal keys for fixed-size digests.

pub(crate) fn lower(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let encoded = Vec::from_fn(bytes.len() * 2, |i| {
        let byte = bytes[i / 2];
        let digit = if i % 2 == 0 { byte >> 4 } else { byte & 0x0f };
        DIGITS[usize::from(digit)]
    });
    String::from_utf8(encoded).expect("hex digits are ASCII")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_zero_padded_lower_hex_for_every_byte() {
        use std::fmt::Write;

        let bytes: Vec<_> = (0..=u8::MAX).collect();
        let mut expected = String::new();
        for byte in &bytes {
            write!(expected, "{byte:02x}").unwrap();
        }
        assert_eq!(lower(&bytes), expected);
        assert_eq!(lower(&[]), "");
    }
}
