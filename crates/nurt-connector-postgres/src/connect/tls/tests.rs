use super::{Cause, Refused};

#[test]
fn a_refusal_says_why() {
    let texts: Vec<String> = [Cause::Certificate, Cause::Protocol, Cause::Io]
        .into_iter()
        .map(|cause| Refused { cause }.to_string())
        .collect();
    for (at, text) in texts.iter().enumerate() {
        assert!(!text.is_empty());
        assert!(!texts[..at].contains(text), "{text}");
    }
}
