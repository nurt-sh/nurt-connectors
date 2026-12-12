//! Reading any bytes as binary COPY data, cut at any points, for any columns, never panics,
//! allocates within the input's own size (libFuzzer's `-malloc_limit_mb`, which `just fuzz` reads
//! from `copy_decode.options` beside this file, with why it is what it is) and answers only
//! batches that are valid to the last byte of their buffers, whose values take no more bytes than
//! a batch aims at, but a batch of one row, which takes no more than a row may.

#![forbid(unsafe_code)]
#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use nurt_connector_postgres::fuzzing::{Column, Decoder, RecordBatch, bytes_held};

/// The types of a column a byte draws from, as `format_type` prints them; the last is a numeric,
/// whose parameters the next two bytes draw.
///
/// The byte's high bit draws an array of the type.
const TYPES: [&str; 15] = [
    "boolean",
    "smallint",
    "integer",
    "bigint",
    "real",
    "double precision",
    "text",
    "bytea",
    "date",
    "time without time zone",
    "timestamp without time zone",
    "timestamp with time zone",
    "uuid",
    "json",
    "jsonb",
];

/// The bit of a column's byte that draws an array of its type.
const ARRAY: u8 = 0x80;

/// The most columns a table of the input has; a table of none is one a read selects no column
/// of, as a keyless table with every column excluded.
const COLUMNS: u8 = 6;

/// The most rows of a batch, and the most cuts of the stream.
const ROWS: u8 = 32;
const CUTS: u8 = 4;

/// The most bytes a row's values take, which the high bits of the byte of the rows draw: no limit
/// but Arrow's where they are clear, and from a few bytes to more than an input holds.
///
/// A batch is ended at half of them, as a read ends one at half a frame.
const BYTES: [usize; 8] = [usize::MAX, 8, 24, 64, 256, 1024, 4096, 65_536];

/// What the input holds before the stream: the rows and bytes of a batch, the columns, and where
/// the stream is cut; the rest of the input is the stream, header and all.
struct Draw<'a> {
    rest: &'a [u8],
}

impl Draw<'_> {
    fn byte(&mut self) -> Option<u8> {
        let (first, rest) = self.rest.split_first()?;
        self.rest = rest;
        Some(*first)
    }
}

fn column(draw: &mut Draw<'_>) -> Option<Column> {
    let kind = draw.byte()?;
    let array = kind & ARRAY != 0;
    match TYPES.get(usize::from(kind & !ARRAY) % (TYPES.len() + 1)) {
        Some(text) => Some(Column::read(text, array)),
        None => {
            let precision = 1 + draw.byte()? % 76;
            let scale = draw.byte()? % (precision + 1);
            Some(Column::read(
                &format!("numeric({precision},{scale})"),
                array,
            ))
        }
    }
}

/// Checks a batch as its buffers hold it, not as it claims to, and its values against the bytes
/// a batch aims at, or, a batch of one row, against those a row may take.
fn check(batch: &RecordBatch, rows: usize, bytes: usize) {
    let held = bytes_held(batch);
    let most = if batch.num_rows() == 1 {
        bytes
    } else {
        bytes / 2
    };
    assert!(
        held <= most,
        "a batch of {} rows and {held} bytes of values, past {most}",
        batch.num_rows()
    );
    assert!(
        (1..=rows).contains(&batch.num_rows()),
        "a batch of {} rows",
        batch.num_rows()
    );
    for column in batch.columns() {
        column
            .to_data()
            .validate_full()
            .expect("a batch the decoder answered is valid");
    }
}

/// Pushes `chunk`, then empty chunks until no batch is left to answer.
fn push(decoder: &mut Decoder, chunk: Bytes, rows: usize, bytes: usize) -> bool {
    let mut next = decoder.push(chunk);
    loop {
        match next {
            Ok(Some(batch)) => {
                check(&batch, rows, bytes);
                next = decoder.push(Bytes::new());
            }
            Ok(None) => return true,
            Err(_) => return false,
        }
    }
}

fuzz_target!(|input: &[u8]| {
    let mut draw = Draw { rest: input };
    let Some(sizes) = draw.byte() else {
        return;
    };
    let rows = 1 + usize::from(sizes % ROWS);
    let bytes = BYTES[usize::from(sizes / ROWS)];
    let Some(count) = draw.byte().map(|byte| byte % (COLUMNS + 1)) else {
        return;
    };
    let mut columns = Vec::new();
    for _ in 0..count {
        let Some(column) = column(&mut draw) else {
            return;
        };
        columns.push(column);
    }
    let Some(cuts) = draw.byte().map(|byte| byte % (CUTS + 1)) else {
        return;
    };
    let mut at = Vec::new();
    for _ in 0..cuts {
        let (Some(high), Some(low)) = (draw.byte(), draw.byte()) else {
            return;
        };
        at.push(usize::from(u16::from_be_bytes([high, low])));
    }
    let stream = Bytes::copy_from_slice(draw.rest);
    let mut at: Vec<usize> = at.into_iter().map(|cut| cut % (stream.len() + 1)).collect();
    at.sort_unstable();
    let mut decoder = Decoder::new(&columns, rows, bytes / 2, bytes);
    let mut from = 0;
    for to in at.into_iter().chain([stream.len()]) {
        if !push(&mut decoder, stream.slice(from..to), rows, bytes) {
            return;
        }
        from = to;
    }
    if let Ok(Some(batch)) = decoder.finish() {
        check(&batch, rows, bytes);
    }
});
