//! Postgres's binary `numeric`: an integer of a given scale written as base-10000 digits, and
//! read back exactly, with no text or float between.

#[cfg(test)]
mod tests;

use std::error::Error;

use bytes::{BufMut as _, BytesMut};
use nurt_connector::arrow_buffer::i256;

/// The sign of a numeric's binary form where it is negative.
const NUMERIC_NEGATIVE: u16 = 0x4000;

/// The digits of a numeric's binary form, in base 10000, each holding four decimal digits.
const NUMERIC_BASE: u64 = 10_000;

/// The base-10000 digits a numeric of 256 bits needs, and one more where its fraction is padded.
const NUMERIC_DIGITS: usize = 21;

/// What a value is cut into on its way to base-10000 digits: 16 decimal digits, four base-10000
/// digits, which 64 bits hold.
const NUMERIC_CHUNK: i128 = 10_000_000_000_000_000;

/// Writes `value`, an integer of `scale` digits after the point, as Postgres's binary numeric of
/// display scale `dscale`: its count of digits, weight, sign and display scale, then its digits in
/// base 10000, the most significant first and none zero at either end.
pub(crate) fn numeric_to_sql(value: i256, scale: u8, dscale: u16, out: &mut BytesMut) {
    Numeric::new(value, scale).put(dscale, out);
}

/// The value of the binary numeric `raw` as an integer of `scale` digits after the point; an
/// error where it is not a finite number, has a digit finer than `scale`, or exceeds 256 bits.
pub(crate) fn numeric_from_sql(
    raw: &[u8],
    scale: u8,
) -> Result<i256, Box<dyn Error + Sync + Send>> {
    let field = |at: usize| -> Result<[u8; 2], Box<dyn Error + Sync + Send>> {
        raw.get(at..at + 2)
            .and_then(|field| field.try_into().ok())
            .ok_or_else(|| "a numeric is cut short".into())
    };
    let count = usize::from(u16::from_be_bytes(field(0)?));
    let weight = i64::from(i16::from_be_bytes(field(2)?));
    let negative = match u16::from_be_bytes(field(4)?) {
        0 => false,
        NUMERIC_NEGATIVE => true,
        _ => return Err("a numeric is not a finite number".into()),
    };
    if raw.len() != 8 + 2 * count {
        return Err("a numeric's length does not fit its digits".into());
    }
    let ten = i256::from_i128(10);
    let mut total = i256::ZERO;
    for position in 0..count {
        let digit = u16::from_be_bytes(field(8 + 2 * position)?);
        if u64::from(digit) >= NUMERIC_BASE {
            return Err("a numeric has a digit past its base".into());
        }
        if digit == 0 {
            continue;
        }
        // The power of ten one of this digit counts, in units of the scale.
        let power = 4 * (weight - i64::try_from(position)?) + i64::from(scale);
        let part = if let Ok(power) = u32::try_from(power) {
            ten.checked_pow(power)
                .and_then(|place| place.checked_mul(i256::from(i32::from(digit))))
                .ok_or("a numeric exceeds 256 bits")?
        } else {
            let divisor = u32::try_from(-power)
                .ok()
                .and_then(|exponent| 10_u32.checked_pow(exponent))
                .filter(|divisor| u32::from(digit) % divisor == 0)
                .ok_or("a numeric has a digit finer than its scale")?;
            i256::from(i64::from(u32::from(digit) / divisor))
        };
        total = total
            .checked_add(part)
            .ok_or("a numeric exceeds 256 bits")?;
    }
    Ok(if negative { -total } else { total })
}

/// A numeric's binary form, but its display scale.
pub(super) struct Numeric {
    negative: bool,
    weight: i16,
    /// The base-10000 digits, the least significant first, of which those from `low` to `high`
    /// are written: zero digits at either end are not.
    digits: [u16; NUMERIC_DIGITS],
    low: usize,
    high: usize,
}

impl Numeric {
    /// `value`, an integer of `scale` digits after the point.
    pub(super) fn new(value: i256, scale: u8) -> Self {
        // The digits after the point fill whole base-10000 digits once `pad` zeros follow them.
        let fraction = usize::from(scale).div_ceil(4);
        let pad = u32::try_from(fraction * 4 - usize::from(scale)).expect("fewer than four");
        let multiplier = 10_u64.pow(pad);
        let chunk = i256::from_i128(NUMERIC_CHUNK);
        let mut digits = [0; NUMERIC_DIGITS];
        let mut high = 0;
        let mut carry = 0;
        let mut rest = value;
        // Each chunk shrinks the rest sixteen digits towards zero, so this ends within five.
        while rest != i256::ZERO {
            let mut part = u64::try_from(rest.wrapping_rem(chunk).as_i128().unsigned_abs())
                .expect("a remainder of a chunk fits 64 bits");
            rest = rest.wrapping_div(chunk);
            for _ in 0..4 {
                let padded = part % NUMERIC_BASE * multiplier + carry;
                digits[high] = u16::try_from(padded % NUMERIC_BASE).expect("a base-10000 digit");
                carry = padded / NUMERIC_BASE;
                part /= NUMERIC_BASE;
                high += 1;
            }
        }
        // What carries out of the last digit is the next; a zero there goes with the others.
        digits[high] = u16::try_from(carry).expect("a carry is less than a digit");
        high += 1;
        while high > 0 && digits[high - 1] == 0 {
            high -= 1;
        }
        let low = digits[..high]
            .iter()
            .position(|&digit| digit != 0)
            .unwrap_or(high);
        let weight = if high == 0 {
            0
        } else {
            short(high) - 1 - short(fraction)
        };
        Self {
            negative: value.is_negative(),
            weight,
            digits,
            low,
            high,
        }
    }

    /// The bytes [`put`](Self::put) writes.
    pub(super) fn length(&self) -> i32 {
        8 + 2 * i32::from(short(self.high - self.low))
    }

    pub(super) fn put(&self, dscale: u16, out: &mut BytesMut) {
        let digits = &self.digits[self.low..self.high];
        out.put_i16(short(digits.len()));
        out.put_i16(self.weight);
        out.put_u16(if self.negative { NUMERIC_NEGATIVE } else { 0 });
        out.put_u16(dscale);
        for &digit in digits.iter().rev() {
            out.put_u16(digit);
        }
    }
}

/// `count`, a count of a numeric's digits, as the 16 bits its binary form holds it in.
fn short(count: usize) -> i16 {
    i16::try_from(count).expect("a numeric has at most 21 digits")
}
