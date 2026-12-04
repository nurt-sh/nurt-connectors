//! Following any bytes as the server's side of a login, cut at any points, under each choice of
//! what the configuration allows, never panics, holds nothing that grows with the input (the
//! allocation limit `just fuzz` sets, which a follower that held a message's length would pass),
//! and comes to the same verdict however the bytes are cut: the connection ends, or does not, at
//! the same place, for the same reason, and with the same knowledge of whether a password was
//! asked for.

#![forbid(unsafe_code)]
#![no_main]

use libfuzzer_sys::fuzz_target;
use nurt_connector_postgres::fuzzing::{Inspector, Verdict};

/// The most cuts of the stream.
const CUTS: u8 = 6;

/// What the stream comes to when the inspector is given every byte alone: the verdict, whether a
/// password was asked for, and the offset of the byte that ended the connection, where one did.
fn byte_by_byte(stream: &[u8], cleartext: bool, md5: bool) -> (Verdict, bool, Option<usize>) {
    let mut inspector = Inspector::new(cleartext, md5);
    let mut verdict = inspector.follow(&[]);
    for (offset, byte) in stream.iter().enumerate() {
        verdict = inspector.follow(&[*byte]);
        if verdict.ends_the_connection() {
            return (verdict, inspector.asked_for_password(), Some(offset));
        }
    }
    (verdict, inspector.asked_for_password(), None)
}

fn check(stream: &[u8], cuts: &[usize], cleartext: bool, md5: bool) {
    let (verdict, asked, ended_at) = byte_by_byte(stream, cleartext, md5);

    // The stream in one piece.
    let mut whole = Inspector::new(cleartext, md5);
    assert_eq!(whole.follow(stream), verdict, "whole");
    assert_eq!(whole.asked_for_password(), asked, "whole");
    // What is answered once the connection ended is answered again.
    if verdict.ends_the_connection() {
        assert_eq!(whole.follow(&[0]), verdict, "after the end");
        assert_eq!(whole.follow(&[]), verdict, "after the end, with nothing");
    }

    // The stream in the pieces the cuts make.
    let mut cut = Inspector::new(cleartext, md5);
    let mut from = 0;
    let mut last = Verdict::Following;
    let mut ended_in = None;
    for &to in cuts.iter().chain([&stream.len()]) {
        last = cut.follow(&stream[from..to]);
        if last.ends_the_connection() {
            ended_in = Some(from..to);
            break;
        }
        from = to;
    }
    assert_eq!(last, verdict, "cut at {cuts:?}");
    assert_eq!(cut.asked_for_password(), asked, "cut at {cuts:?}");
    // The connection ends in the piece that holds the byte that ends it, and in no other.
    match (ended_at, ended_in) {
        (Some(offset), Some(piece)) => {
            assert!(piece.contains(&offset), "ended at {offset}, in {piece:?}");
        }
        (None, None) => {}
        (ended_at, ended_in) => panic!("ended at {ended_at:?}, in {ended_in:?}"),
    }
}

fuzz_target!(|input: &[u8]| {
    let Some((&count, input)) = input.split_first() else {
        return;
    };
    let count = usize::from(count % (CUTS + 1));
    let Some((positions, stream)) = input.split_at_checked(2 * count) else {
        return;
    };
    let mut cuts: Vec<usize> = positions
        .chunks_exact(2)
        .map(|pair| usize::from(u16::from_be_bytes([pair[0], pair[1]])) % (stream.len() + 1))
        .collect();
    cuts.sort_unstable();
    for cleartext in [false, true] {
        for md5 in [false, true] {
            check(stream, &cuts, cleartext, md5);
        }
    }
});
