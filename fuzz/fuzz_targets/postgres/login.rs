//! Following any bytes as the server's side of a login, cut at any points, under each choice of
//! what the configuration allows, never panics, holds nothing that grows with the input (the
//! allocation limit `just fuzz` reads from `login.options` beside this file, which a follower that
//! held a message's length would trip), and comes to the same verdict however the bytes are cut:
//! the connection ends, or does not, at the same place, for the same reason, and with the same
//! knowledge of whether a password was asked for.
//!
//! The verdict is the policy's, read from the stream by a parser of its own: a request for
//! cleartext or MD5 that is not allowed ends the connection, and one that is, or one for `SASL`,
//! does not.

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

/// The longest authentication message the policy follows, as the protocol's reading of a login
/// has it: past it the stream is not a login.
const LONGEST_AUTHENTICATION: usize = 8 * 1024;

/// What the policy says of `stream`, read as the server's messages, with no state machine and no
/// part of the inspector: the first authentication request of a way that is not allowed ends the
/// connection, as does a message whose length is not the protocol's; `AuthenticationOk` ends the
/// login; `SASL` and the ways that are allowed go by; and a stream that stops short of any of
/// those has not decided yet.
fn policy(stream: &[u8], cleartext: bool, md5: bool) -> Verdict {
    let mut at = 0;
    loop {
        let Some(header) = stream.get(at..at + 5) else {
            return Verdict::Following;
        };
        let length = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        let Ok(length) = usize::try_from(length) else {
            return Verdict::Malformed;
        };
        if length < 4 {
            return Verdict::Malformed;
        }
        let end = at + 1 + length;
        if header[0] == b'R' {
            if length < 8 || length > LONGEST_AUTHENTICATION {
                return Verdict::Malformed;
            }
            let Some(code) = stream.get(at + 5..at + 9) else {
                return Verdict::Following;
            };
            match i32::from_be_bytes([code[0], code[1], code[2], code[3]]) {
                0 => return Verdict::Done,
                3 if !cleartext => return Verdict::CleartextRefused,
                5 if !md5 => return Verdict::Md5Refused,
                _ => {}
            }
        }
        if end > stream.len() {
            return Verdict::Following;
        }
        at = end;
    }
}

fn check(stream: &[u8], cuts: &[usize], cleartext: bool, md5: bool) {
    let (verdict, asked, ended_at) = byte_by_byte(stream, cleartext, md5);

    // What the policy says, whatever the inspector does: a login that asks for a way that is not
    // allowed ends, and one that asks for a way that is, or for `SASL`, does not.
    assert_eq!(verdict, policy(stream, cleartext, md5), "the policy");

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
