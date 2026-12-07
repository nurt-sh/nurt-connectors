use bytes::BytesMut;
use nurt_connector::arrow_buffer::i256;
use proptest::prelude::*;

use super::{numeric_from_sql, numeric_to_sql};

/// A numeric's binary form, as written here, from the decimal text of `value`: its digits grouped
/// by four from the point.
fn reference(value: i256, scale: u8, dscale: u16) -> Vec<u8> {
    let text = value.to_string();
    let (negative, digits) = match text.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, text.as_str()),
    };
    let scale = usize::from(scale);
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let whole = format!("{whole:0>width$}", width = whole.len().div_ceil(4) * 4);
    let fraction = format!(
        "{fraction:0<width$}",
        width = fraction.len().div_ceil(4) * 4
    );
    let mut groups: Vec<u16> = format!("{whole}{fraction}")
        .as_bytes()
        .chunks(4)
        .map(|group| {
            std::str::from_utf8(group)
                .expect("digits")
                .parse()
                .expect("a group of digits")
        })
        .collect();
    let mut weight = i16::try_from(whole.len() / 4).expect("a short whole") - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    let mut out = Vec::new();
    out.extend(
        i16::try_from(groups.len())
            .expect("few groups")
            .to_be_bytes(),
    );
    out.extend(weight.to_be_bytes());
    out.extend(
        if negative && !groups.is_empty() {
            0x4000_u16
        } else {
            0
        }
        .to_be_bytes(),
    );
    out.extend(dscale.to_be_bytes());
    for group in groups {
        out.extend(group.to_be_bytes());
    }
    out
}

fn written(value: i256, scale: u8, dscale: u16) -> Vec<u8> {
    let mut out = BytesMut::new();
    numeric_to_sql(value, scale, dscale, &mut out);
    out.to_vec()
}

#[test]
fn a_numeric_is_grouped_from_its_point() {
    let value = |value: i128| i256::from_i128(value);
    // Zero, under any scale, is no digits.
    assert_eq!(written(value(0), 3, 7), [0, 0, 0, 0, 0, 0, 0, 7]);
    // 123.45: 123, then 4500.
    assert_eq!(
        written(value(12_345), 2, 2),
        [0, 2, 0, 0, 0, 0, 0, 2, 0, 123, 0x11, 0x94]
    );
    // Five thousandths: 50 ten-thousandths, weight -1.
    assert_eq!(
        written(value(5), 3, 3),
        [0, 1, 0xff, 0xff, 0, 0, 0, 3, 0, 50]
    );
    // -10000: one digit of weight 1, its zero digit left out.
    assert_eq!(
        written(value(-10_000), 0, 0),
        [0, 1, 0, 1, 0x40, 0, 0, 0, 0, 1]
    );
    // 9999.9999 carries nothing: 9999, then 9999.
    assert_eq!(
        written(value(99_999_999), 4, 4),
        [0, 2, 0, 0, 0, 0, 0, 4, 0x27, 0x0f, 0x27, 0x0f]
    );
    // 1.000000001 under scale 9: 1, then 0, 0, 1000, the zero digits between kept.
    assert_eq!(
        written(value(1_000_000_001), 9, 9),
        [0, 4, 0, 0, 0, 0, 0, 9, 0, 1, 0, 0, 0, 0, 0x03, 0xe8]
    );
    for (value, scale) in [
        (i256::MAX, 0),
        (i256::MIN, 0),
        (i256::MAX, 76),
        (i256::MIN, 76),
        (i256::MIN, 3),
        (i256::MAX, 1),
        (i256::from_i128(i128::MIN), 38),
        (i256::from_i128(1), 76),
        (i256::from_i128(-1), 75),
    ] {
        assert_eq!(
            written(value, scale, u16::from(scale)),
            reference(value, scale, u16::from(scale)),
            "{value} under scale {scale}"
        );
    }
}

proptest! {
    #[test]
    fn a_numeric_is_written_as_its_decimal_text_reads(
        low in any::<u128>(),
        high in any::<i128>(),
        narrow in any::<i64>(),
        wide in any::<bool>(),
        scale in 0_u8..=76,
        dscale in any::<u16>(),
    ) {
        let value = if wide {
            i256::from_parts(low, high)
        } else {
            i256::from(narrow)
        };
        prop_assert_eq!(written(value, scale, dscale), reference(value, scale, dscale));
    }
}

#[test]
fn a_numeric_reads_at_its_scale_exactly() {
    let raw = |value: i128, scale: u8| {
        let mut out = BytesMut::new();
        numeric_to_sql(i256::from_i128(value), scale, u16::from(scale), &mut out);
        out.to_vec()
    };
    let read =
        |raw: &[u8], scale: u8| numeric_from_sql(raw, scale).map_err(|error| error.to_string());
    let value = i256::from_i128;
    assert_eq!(read(&raw(12_345, 2), 2), Ok(value(12_345)));
    assert_eq!(read(&raw(12_345, 2), 5), Ok(value(12_345_000)));
    assert!(read(&raw(12_345, 2), 1).is_err());
    assert_eq!(read(&raw(12_340, 2), 1), Ok(value(1_234)));
    assert_eq!(read(&raw(-5, 3), 3), Ok(value(-5)));
    assert_eq!(read(&raw(-5, 3), 4), Ok(value(-50)));
    assert!(read(&raw(-5, 3), 2).is_err());
    assert_eq!(read(&raw(10_000, 4), 0), Ok(value(1)));
    assert_eq!(read(&raw(0, 4), 0), Ok(value(0)));
    // A digit of the fourth place past the scale.
    assert!(read(&raw(1, 4), 0).is_err());
    assert!(read(&raw(1, 8), 3).is_err());
    // A leading zero digit of any weight counts nothing.
    assert_eq!(
        read(&[0, 2, 0x7f, 0xff, 0, 0, 0, 0, 0, 0, 0, 7], 0),
        Err("a numeric exceeds 256 bits".to_owned())
    );
    assert_eq!(read(&[0, 2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7], 0), Ok(value(7)));
    // Ten to the 76th reads, to the 77th does not.
    assert_eq!(
        read(&[0, 1, 0, 19, 0, 0, 0, 0, 0, 1], 0),
        Ok(i256::from_i128(10).checked_pow(76).expect("10^76"))
    );
    assert!(read(&[0, 1, 0, 19, 0, 0, 0, 0, 0, 10], 0).is_err());
    assert!(read(&[0, 1, 0, 20, 0, 0, 0, 0, 0, 1], 0).is_err());
    // A sign that is no number's, a length that is not its digits', a digit past the base.
    for sign in [0xc000_u16, 0xd000, 0xf000, 0x1234] {
        let mut raw = vec![0, 1, 0, 0];
        raw.extend(sign.to_be_bytes());
        raw.extend([0, 0, 0, 1]);
        assert!(read(&raw, 0).is_err(), "{sign:x}");
    }
    assert!(read(&[0, 2, 0, 0, 0, 0, 0, 0, 0, 1], 0).is_err());
    assert!(read(&[0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0], 0).is_err());
    assert!(read(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10], 0).is_err());
    assert_eq!(
        read(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x0f], 0),
        Ok(value(9_999))
    );
    assert!(read(&[0, 1, 0, 0], 0).is_err());
}

proptest! {
    #[test]
    fn a_numeric_reads_as_it_was_written(
        low in any::<u128>(),
        high in any::<i128>(),
        scale in 0_u8..=60,
        more in 0_u8..=16,
    ) {
        let value = i256::from_parts(low, high);
        let mut out = BytesMut::new();
        numeric_to_sql(value, scale, 0, &mut out);
        prop_assert_eq!(numeric_from_sql(&out, scale).ok(), Some(value));
        let scaled = i256::from_i128(10)
            .checked_pow(u32::from(more))
            .and_then(|place| value.checked_mul(place));
        prop_assert_eq!(numeric_from_sql(&out, scale + more).ok(), scaled);
    }
}
