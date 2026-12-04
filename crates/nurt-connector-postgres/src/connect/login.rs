//! Following the server's side of a login, for what the driver does not let the configuration
//! decide: which ways of logging in the connector goes along with.
//!
//! The driver answers whatever the server asks for. This follows the backend's messages from the
//! start of the connection to `AuthenticationOk`, as bytes, and names the first request for a way
//! the configuration does not allow, so that the stream can end the connection before the driver
//! reads it, and so before the password is sent.

#[cfg(test)]
mod tests;

/// The longest authentication message followed: a `SASL` exchange's messages are the longest, and
/// a few hundred bytes.
///
/// A longer one is not a login, and nothing is held for it.
const LONGEST_AUTHENTICATION: i32 = 8 * 1024;

/// The codes of the authentication requests that are decided here.
const CLEARTEXT: i32 = 3;
const MD5: i32 = 5;
const OK: i32 = 0;
const SASL: i32 = 10;

/// Which of the two weaker ways of logging in the configuration allows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Allowed {
    pub(crate) cleartext: bool,
    pub(crate) md5: bool,
}

/// A way of logging in that the server asked for and the configuration does not allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Method {
    /// The password sent as it is.
    Cleartext,
    /// The password sent as an MD5 digest.
    Md5,
}

/// Why a connection ends before the driver sees the server's request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    /// The server asked for a way of logging in that is not allowed.
    Refused(Method),
    /// The server's messages are not the protocol's.
    Malformed,
}

/// How far the login has gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// The server has not yet said the login is done.
    Following,
    /// `AuthenticationOk` went by: nothing more is followed.
    Done,
}

/// Where in a message the follower is.
#[derive(Clone, Copy, Debug)]
enum Place {
    /// Reading a message's type and length, `held` of the five bytes so far.
    Header { bytes: [u8; 5], held: usize },
    /// Reading the code of an authentication message, `held` of its four bytes so far, with
    /// `rest` bytes of the message after the code.
    Code {
        bytes: [u8; 4],
        held: usize,
        rest: u32,
    },
    /// Passing `rest` bytes of a message that is not decided here.
    Skip { rest: u32 },
    /// `AuthenticationOk` went by.
    Done,
    /// Following ended with this, which every later call answers with again.
    Stopped(Stop),
}

/// The state of following one connection's backend messages.
///
/// It holds at most nine bytes, whatever the server sends, and passes none of them on: the
/// stream does that unchanged.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Follower {
    place: Place,
    asked: bool,
}

impl Default for Follower {
    fn default() -> Self {
        Self {
            place: Place::Header {
                bytes: [0; 5],
                held: 0,
            },
            asked: false,
        }
    }
}

impl Follower {
    /// Whether the server has asked for a password, in any way.
    pub(crate) fn asked_for_password(&self) -> bool {
        self.asked
    }

    /// Follows `bytes`, the next ones the server sent, under what `allowed` says.
    pub(crate) fn follow(&mut self, bytes: &[u8], allowed: Allowed) -> Result<Progress, Stop> {
        if let Place::Stopped(stop) = self.place {
            return Err(stop);
        }
        for &byte in bytes {
            match &mut self.place {
                Place::Done => break,
                Place::Stopped(stop) => return Err(*stop),
                Place::Skip { rest } => {
                    *rest -= 1;
                    if *rest == 0 {
                        self.place = Place::default_header();
                    }
                }
                Place::Header {
                    bytes: header,
                    held,
                } => {
                    header[*held] = byte;
                    *held += 1;
                    if *held == header.len() {
                        let (place, stop) = Self::settle(Self::after_header(*header));
                        self.place = place;
                        if let Some(stop) = stop {
                            return Err(stop);
                        }
                    }
                }
                Place::Code {
                    bytes: code,
                    held,
                    rest,
                } => {
                    code[*held] = byte;
                    *held += 1;
                    if *held == code.len() {
                        let rest = *rest;
                        let code = i32::from_be_bytes(*code);
                        self.asked |= matches!(code, CLEARTEXT | MD5 | SASL);
                        let (place, stop) = Self::settle(Self::after_code(code, rest, allowed));
                        self.place = place;
                        if let Some(stop) = stop {
                            return Err(stop);
                        }
                    }
                }
            }
        }
        Ok(if matches!(self.place, Place::Done) {
            Progress::Done
        } else {
            Progress::Following
        })
    }

    /// The place a step came to, which is a stop that is kept, and the stop where it is one.
    fn settle(step: Result<Place, Stop>) -> (Place, Option<Stop>) {
        match step {
            Ok(next) => (next, None),
            Err(why) => (Place::Stopped(why), Some(why)),
        }
    }

    /// Where a message goes on from its type and length.
    fn after_header(header: [u8; 5]) -> Result<Place, Stop> {
        let length = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        // The length counts itself, and not the type.
        let payload = u32::try_from(length.checked_sub(4).ok_or(Stop::Malformed)?)
            .map_err(|_| Stop::Malformed)?;
        if header[0] != b'R' {
            return Ok(Place::skip(payload));
        }
        if length > LONGEST_AUTHENTICATION || payload < 4 {
            return Err(Stop::Malformed);
        }
        Ok(Place::Code {
            bytes: [0; 4],
            held: 0,
            rest: payload - 4,
        })
    }

    /// Where an authentication message goes on from its code.
    fn after_code(code: i32, rest: u32, allowed: Allowed) -> Result<Place, Stop> {
        match code {
            OK => Ok(Place::Done),
            CLEARTEXT if !allowed.cleartext => Err(Stop::Refused(Method::Cleartext)),
            MD5 if !allowed.md5 => Err(Stop::Refused(Method::Md5)),
            _ => Ok(Place::skip(rest)),
        }
    }
}

impl Place {
    /// Passing `rest` bytes of a message that is not decided here, none of them where it is over.
    fn skip(rest: u32) -> Self {
        if rest == 0 {
            Self::default_header()
        } else {
            Self::Skip { rest }
        }
    }

    fn default_header() -> Self {
        Self::Header {
            bytes: [0; 5],
            held: 0,
        }
    }
}
