//! Following the server's side of a login, for the one thing the driver does not let the
//! configuration decide: which ways of logging in the connector goes along with.
//!
//! The driver answers whatever the server asks for. This follows the backend's messages from the
//! start of the connection to `AuthenticationOk`, as bytes, and names the first request for a way
//! the configuration does not allow, so that the stream can end the connection before the driver
//! reads it, and so before the password is sent.

#[cfg(test)]
mod tests;

/// The longest authentication message followed: a SASL exchange's messages are the longest, and
/// a few hundred bytes. A longer one is not a login, and nothing is held for it.
const LONGEST_AUTHENTICATION: i32 = 8 * 1024;

/// The codes of the authentication requests that are decided here.
const CLEARTEXT: i32 = 3;
const MD5: i32 = 5;
const OK: i32 = 0;

/// Which of the two weaker ways of logging in the configuration allows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Allowed {
    pub(super) cleartext: bool,
    pub(super) md5: bool,
}

/// A way of logging in that the server asked for and the configuration does not allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Method {
    /// The password sent as it is.
    Cleartext,
    /// The password sent as an MD5 digest.
    Md5,
}

/// Why a connection ends before the driver sees the server's request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    /// The server asked for a way of logging in that is not allowed.
    Refused(Method),
    /// The server's messages are not the protocol's.
    Malformed,
}

/// How far the login has gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Progress {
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
}

/// The state of following one connection's backend messages.
///
/// It holds at most nine bytes, whatever the server sends, and passes none of them on: the
/// stream does that unchanged.
#[derive(Clone, Copy, Debug)]
pub(super) struct Follower {
    place: Place,
}

impl Default for Follower {
    fn default() -> Self {
        Self {
            place: Place::Header {
                bytes: [0; 5],
                held: 0,
            },
        }
    }
}

impl Follower {
    /// Follows `bytes`, the next ones the server sent, under what `allowed` says.
    pub(super) fn follow(&mut self, mut bytes: &[u8], allowed: Allowed) -> Result<Progress, Stop> {
        while !bytes.is_empty() {
            match &mut self.place {
                Place::Done => return Ok(Progress::Done),
                Place::Skip { rest } => {
                    let taken = u32::try_from(bytes.len()).map_or(*rest, |len| len.min(*rest));
                    *rest -= taken;
                    bytes = &bytes[usize::try_from(taken).unwrap_or(bytes.len())..];
                    if *rest == 0 {
                        self.place = Place::default_header();
                    }
                }
                Place::Header {
                    bytes: header,
                    held,
                } => {
                    let take = bytes.len().min(header.len() - *held);
                    header[*held..*held + take].copy_from_slice(&bytes[..take]);
                    *held += take;
                    bytes = &bytes[take..];
                    if *held == header.len() {
                        self.place = Self::after_header(*header)?;
                    }
                }
                Place::Code {
                    bytes: code,
                    held,
                    rest,
                } => {
                    let take = bytes.len().min(code.len() - *held);
                    code[*held..*held + take].copy_from_slice(&bytes[..take]);
                    *held += take;
                    bytes = &bytes[take..];
                    if *held == code.len() {
                        let rest = *rest;
                        self.place = Self::after_code(i32::from_be_bytes(*code), rest, allowed)?;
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

    /// Where a message goes on from its type and length.
    fn after_header(header: [u8; 5]) -> Result<Place, Stop> {
        let length = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        // The length counts itself, and not the type.
        let payload = u32::try_from(length.checked_sub(4).ok_or(Stop::Malformed)?)
            .map_err(|_| Stop::Malformed)?;
        if header[0] != b'R' {
            return Ok(if payload == 0 {
                Place::default_header()
            } else {
                Place::Skip { rest: payload }
            });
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
            _ if rest == 0 => Ok(Place::default_header()),
            _ => Ok(Place::Skip { rest }),
        }
    }
}

impl Place {
    fn default_header() -> Self {
        Self::Header {
            bytes: [0; 5],
            held: 0,
        }
    }
}
