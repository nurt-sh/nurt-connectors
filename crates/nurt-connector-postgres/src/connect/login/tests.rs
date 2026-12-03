use super::{Allowed, Follower, Method, Progress, Stop};

const NOTHING: Allowed = Allowed {
    cleartext: false,
    md5: false,
};
const EVERYTHING: Allowed = Allowed {
    cleartext: true,
    md5: true,
};

/// A backend message of `kind` whose payload is `payload`.
fn message(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![kind];
    let length = i32::try_from(payload.len() + 4).expect("a short message");
    bytes.extend(length.to_be_bytes());
    bytes.extend(payload);
    bytes
}

fn authentication(code: i32, rest: &[u8]) -> Vec<u8> {
    let mut payload = code.to_be_bytes().to_vec();
    payload.extend(rest);
    message(b'R', &payload)
}

fn follow_whole(bytes: &[u8], allowed: Allowed) -> Result<Progress, Stop> {
    Follower::default().follow(bytes, allowed)
}

/// What following `bytes` comes to when it arrives in two reads split at `at`.
fn follow_split(bytes: &[u8], at: usize, allowed: Allowed) -> Result<Progress, Stop> {
    let mut follower = Follower::default();
    let (first, second) = bytes.split_at(at);
    follower.follow(first, allowed)?;
    follower.follow(second, allowed)
}

/// Whatever the split, the result is the whole's.
fn assert_split_alike(bytes: &[u8], allowed: Allowed) {
    let whole = follow_whole(bytes, allowed);
    for at in 0..=bytes.len() {
        assert_eq!(follow_split(bytes, at, allowed), whole, "split at {at}");
    }
    let mut follower = Follower::default();
    let mut last = Ok(Progress::Following);
    for byte in bytes {
        last = follower.follow(&[*byte], allowed);
        if last.is_err() {
            break;
        }
    }
    assert_eq!(last, whole, "one byte at a time");
}

fn sasl_login() -> Vec<u8> {
    let mut bytes = authentication(10, b"SCRAM-SHA-256\0\0");
    bytes.extend(authentication(11, b"r=abc,s=def,i=4096"));
    bytes.extend(authentication(12, b"v=ghi"));
    bytes.extend(authentication(0, b""));
    bytes
}

#[test]
fn a_sasl_login_passes_to_its_end() {
    let bytes = sasl_login();
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Done));
    assert_split_alike(&bytes, NOTHING);
}

#[test]
fn a_login_that_has_not_ended_is_followed() {
    let bytes = authentication(10, b"SCRAM-SHA-256\0\0");
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Following));
    assert_eq!(follow_whole(&[], NOTHING), Ok(Progress::Following));
}

#[test]
fn ok_after_sasl_is_the_end_and_what_follows_is_not_followed() {
    let mut bytes = sasl_login();
    // Messages after AuthenticationOk, even ones that would be refused or malformed.
    bytes.extend(authentication(3, b""));
    bytes.extend([b'Z', 0xff, 0xff, 0xff, 0xff]);
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Done));
    assert_split_alike(&bytes, NOTHING);
}

#[test]
fn an_error_before_the_login_ends_passes() {
    let mut bytes = message(b'E', b"SFATAL\0C28P01\0Mpassword authentication failed\0\0");
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Following));
    bytes.extend(authentication(0, b""));
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Done));
    assert_split_alike(&bytes, NOTHING);
}

#[test]
fn a_notice_and_a_version_negotiation_pass() {
    let mut bytes = message(b'v', &[0, 3, 0, 0, 0, 0, 0, 0]);
    bytes.extend(message(b'N', b"SNOTICE\0\0"));
    bytes.extend(message(b'N', b""));
    bytes.extend(authentication(0, b""));
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Done));
    assert_split_alike(&bytes, NOTHING);
}

#[test]
fn cleartext_is_refused_unless_allowed() {
    let mut bytes = message(b'v', &[0, 3, 0, 0, 0, 0, 0, 0]);
    bytes.extend(authentication(3, b""));
    bytes.extend(authentication(0, b""));
    assert_eq!(
        follow_whole(&bytes, NOTHING),
        Err(Stop::Refused(Method::Cleartext))
    );
    assert_split_alike(&bytes, NOTHING);
    let md5_only = Allowed {
        cleartext: false,
        md5: true,
    };
    assert_eq!(
        follow_whole(&bytes, md5_only),
        Err(Stop::Refused(Method::Cleartext))
    );
    let cleartext = Allowed {
        cleartext: true,
        md5: false,
    };
    assert_eq!(follow_whole(&bytes, cleartext), Ok(Progress::Done));
    assert_split_alike(&bytes, cleartext);
}

#[test]
fn md5_is_refused_unless_allowed() {
    let mut bytes = authentication(5, &[1, 2, 3, 4]);
    bytes.extend(authentication(0, b""));
    assert_eq!(
        follow_whole(&bytes, NOTHING),
        Err(Stop::Refused(Method::Md5))
    );
    assert_split_alike(&bytes, NOTHING);
    let cleartext_only = Allowed {
        cleartext: true,
        md5: false,
    };
    assert_eq!(
        follow_whole(&bytes, cleartext_only),
        Err(Stop::Refused(Method::Md5))
    );
    assert_eq!(follow_whole(&bytes, EVERYTHING), Ok(Progress::Done));
    assert_split_alike(&bytes, EVERYTHING);
}

#[test]
fn a_refusal_comes_before_the_rest_of_the_message_arrives() {
    // The code is enough: the salt, which has not arrived, is not waited for.
    let bytes = &authentication(5, &[1, 2, 3, 4])[..9];
    assert_eq!(
        follow_whole(bytes, NOTHING),
        Err(Stop::Refused(Method::Md5))
    );
}

#[test]
fn a_bad_length_is_malformed() {
    for length in [i32::MIN, -1, 0, 1, 3] {
        for kind in *b"REN" {
            let mut bytes = vec![kind];
            bytes.extend(length.to_be_bytes());
            assert_eq!(
                follow_whole(&bytes, NOTHING),
                Err(Stop::Malformed),
                "{length}"
            );
            assert_split_alike(&bytes, NOTHING);
        }
    }
    // An authentication message with no room for its code.
    for length in 4..8 {
        let mut bytes = vec![b'R'];
        bytes.extend(i32::to_be_bytes(length));
        bytes.extend([0; 4]);
        assert_eq!(
            follow_whole(&bytes, NOTHING),
            Err(Stop::Malformed),
            "{length}"
        );
    }
}

#[test]
fn an_authentication_message_over_the_limit_is_malformed_unread() {
    let mut bytes = vec![b'R'];
    bytes.extend(i32::MAX.to_be_bytes());
    assert_eq!(follow_whole(&bytes, EVERYTHING), Err(Stop::Malformed));
    let mut bytes = vec![b'R'];
    bytes.extend((8 * 1024 + 1_i32).to_be_bytes());
    assert_eq!(follow_whole(&bytes, EVERYTHING), Err(Stop::Malformed));
    // At the limit it is followed.
    let mut bytes = vec![b'R'];
    bytes.extend((8 * 1024_i32).to_be_bytes());
    assert_eq!(follow_whole(&bytes, EVERYTHING), Ok(Progress::Following));
}

#[test]
fn a_long_message_that_is_not_authentication_is_skipped_not_held() {
    let mut bytes = message(b'E', &vec![b'x'; 100_000]);
    bytes.extend(authentication(0, b""));
    assert_eq!(follow_whole(&bytes, NOTHING), Ok(Progress::Done));
    assert_split_alike(&bytes[..300], NOTHING);
}

#[test]
fn a_weak_request_after_sasl_began_is_refused() {
    let mut bytes = authentication(10, b"SCRAM-SHA-256\0\0");
    bytes.extend(authentication(11, b"r=abc,s=def,i=4096"));
    bytes.extend(authentication(3, b""));
    bytes.extend(authentication(0, b""));
    assert_eq!(
        follow_whole(&bytes, NOTHING),
        Err(Stop::Refused(Method::Cleartext))
    );
    assert_split_alike(&bytes, NOTHING);
    let mut bytes = authentication(10, b"SCRAM-SHA-256\0\0");
    bytes.extend(authentication(5, &[1, 2, 3, 4]));
    assert_eq!(
        follow_whole(&bytes, NOTHING),
        Err(Stop::Refused(Method::Md5))
    );
}

#[test]
fn a_stop_is_kept() {
    let bad = [b'R', 0xff, 0xff, 0xff, 0xff];
    let refused = authentication(5, &[1, 2, 3, 4]);
    for (bytes, stop) in [
        (bad.to_vec(), Stop::Malformed),
        (refused, Stop::Refused(Method::Md5)),
    ] {
        let mut follower = Follower::default();
        assert_eq!(follower.follow(&bytes, NOTHING), Err(stop));
        // Whatever follows, in any amount, is the same stop and no panic.
        for later in [&b""[..], b"x", &bytes, &[0; 64]] {
            assert_eq!(follower.follow(later, NOTHING), Err(stop), "{later:?}");
        }
    }
}

#[test]
fn the_follower_knows_whether_a_password_was_asked_for() {
    let mut follower = Follower::default();
    follower
        .follow(&message(b'N', b"SNOTICE\0\0"), NOTHING)
        .expect("a notice");
    assert!(!follower.asked_for_password());
    follower
        .follow(&authentication(10, b"SCRAM-SHA-256\0\0"), NOTHING)
        .expect("sasl");
    assert!(follower.asked_for_password());
    let mut follower = Follower::default();
    follower
        .follow(&authentication(0, b""), NOTHING)
        .expect("trust");
    assert!(!follower.asked_for_password());
}
