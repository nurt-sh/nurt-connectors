//! What `jsonb` does not hold of JSON text: a string escaping a NUL, and a number past
//! `numeric`, which `jsonb` keeps numbers as.

use std::iter::{Copied, Peekable};
use std::slice;

use super::Refusal;

/// The largest exponent a `jsonb` number may have: what Postgres 15 reads, one less than later
/// majors do.
const JSONB_EXPONENT: i64 = 1_073_741_822;

/// The most digits a `jsonb` number may have after its point.
const JSONB_SCALE: i64 = 16_383;

/// The highest power of ten a `jsonb` number's leading digit may have: base-10000 weight 32767.
const JSONB_POWER: i64 = 131_071;

/// What JSON text is scanned as: its bytes, each taken once.
type Scan<'a> = Peekable<Copied<slice::Iter<'a, u8>>>;

/// Refuses the JSON `text` where `jsonb` does not hold it: as text where a string escapes a NUL,
/// which Postgres's text does not store, and as out of range where a number lies past `numeric`,
/// which `jsonb` keeps numbers as.
///
/// Text that is not JSON is passed over as far as it can be, for Postgres to refuse.
pub(super) fn jsonb(text: &[u8]) -> Result<(), Refusal> {
    let mut scan = text.iter().copied().peekable();
    while let Some(byte) = scan.next() {
        match byte {
            b'"' => string(&mut scan)?,
            b'-' | b'0'..=b'9' => number(byte, &mut scan)?,
            _ => {}
        }
    }
    Ok(())
}

/// Takes the rest of a JSON string, its closing quote included; refused where it escapes a NUL.
fn string(scan: &mut Scan<'_>) -> Result<(), Refusal> {
    while let Some(byte) = scan.next() {
        match byte {
            b'"' => return Ok(()),
            b'\\' => {
                // Taken whatever it is, so an escaped quote does not end the string.
                let escaped = scan.next();
                let nul = [Some(b'0'); 4];
                if escaped == Some(b'u')
                    && [scan.next(), scan.next(), scan.next(), scan.next()] == nul
                {
                    return Err(Refusal::Nul);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The digits of one part of a JSON number: how many, and how many come before the first that is
/// not zero, where one is.
#[derive(Clone, Copy, Default)]
struct Digits {
    count: i64,
    leading: Option<i64>,
}

impl Digits {
    /// These, and `digit` after them.
    fn and(mut self, digit: u8) -> Self {
        if self.leading.is_none() && digit != b'0' {
            self.leading = Some(self.count);
        }
        self.count += 1;
        self
    }

    /// These, and the digits `scan` holds next.
    fn more(mut self, scan: &mut Scan<'_>) -> Self {
        while let Some(digit) = scan.next_if(u8::is_ascii_digit) {
            self = self.and(digit);
        }
        self
    }
}

/// Takes the rest of a JSON number that starts with `first`; refused where `numeric` does not
/// hold it: where its exponent is past what Postgres reads, where it has more digits after the
/// point than `numeric` keeps, or where its leading digit lies past the highest power `numeric`
/// has.
fn number(first: u8, scan: &mut Scan<'_>) -> Result<(), Refusal> {
    let whole = if first == b'-' {
        Digits::default()
    } else {
        Digits::default().and(first)
    };
    let whole = whole.more(scan);
    let fraction = match scan.next_if_eq(&b'.') {
        Some(_) => Digits::default().more(scan),
        None => Digits::default(),
    };
    let mut exponent: i64 = 0;
    if scan.next_if(|byte| matches!(byte, b'e' | b'E')).is_some() {
        let negative = scan.next_if_eq(&b'-').is_some();
        scan.next_if_eq(&b'+');
        while let Some(digit) = scan.next_if(u8::is_ascii_digit) {
            exponent = exponent
                .saturating_mul(10)
                .saturating_add(i64::from(digit - b'0'));
        }
        if exponent > JSONB_EXPONENT {
            return Err(Refusal::OutOfRange);
        }
        if negative {
            exponent = -exponent;
        }
    }
    if fraction.count - exponent > JSONB_SCALE {
        return Err(Refusal::OutOfRange);
    }
    // The power of ten the leading digit that is not zero has, as written.
    let leading = match (whole.leading, fraction.leading) {
        (Some(zeros), _) => Some(whole.count - 1 - zeros),
        (None, Some(zeros)) => Some(-1 - zeros),
        (None, None) => None,
    };
    if leading.is_some_and(|power| power + exponent > JSONB_POWER) {
        return Err(Refusal::OutOfRange);
    }
    Ok(())
}
