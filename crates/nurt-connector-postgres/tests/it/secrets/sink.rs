//! What the process traces and logs from the scan's start to its end, each looked through for the
//! values the scan watches as it is said.
//!
//! That is every `tracing` event and span, with each field it records, at every level, every
//! `log` record, the driver's among them, and every panic the process's panic hook is shown.
//!
//! It listens without a pause, so a record said once a boundary's call has returned, as a host
//! logs what a spawned connector wrote before it exited, is heard with the next boundary, or at
//! the end. The test's own statements, which plant the values, carry [`OWN`], and their records
//! are not heard.
//!
//! A record is looked through as it is said, not kept: a process that runs every test at once
//! traces far more than the scan's own boundaries, and none of it needs keeping.

use std::fmt::{self, Write as _};
use std::mem;
use std::panic;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};

/// What starts each statement of the test's own: the driver logs a statement's text, and a
/// record that holds this is not the connector's or the engine's.
pub(super) const OWN: &str = "/* the secret scan's own statement */";

/// A value the scan watches for, by its name, in each form it could be said in.
#[derive(Debug)]
pub(super) struct Watched {
    /// What the value is.
    pub(super) name: String,
    /// The texts any of which says it.
    pub(super) forms: Vec<String>,
}

/// What the process traced and logged while a boundary was crossed.
#[derive(Debug, Default)]
pub(super) struct Heard {
    /// How many events, spans, fields recorded later and log records were said.
    pub(super) said: u64,
    /// Each watched value said, by its name, beside the record that said it.
    pub(super) found: Vec<(String, String)>,
}

/// What hears the process, once it is installed.
struct Sink {
    /// Whether the scan has begun and not ended: what is said otherwise is another test's.
    listening: AtomicBool,
    watched: OnceLock<Vec<Watched>>,
    heard: Mutex<Heard>,
    /// The id the last span opened was given.
    spans: AtomicU64,
}

static SINK: Sink = Sink {
    listening: AtomicBool::new(false),
    watched: OnceLock::new(),
    heard: Mutex::new(Heard {
        said: 0,
        found: Vec::new(),
    }),
    spans: AtomicU64::new(0),
};

impl Sink {
    /// Looks through what `said` writes, while the scan runs.
    fn hear(&self, said: impl FnOnce(&mut String)) {
        if !self.listening.load(Ordering::Acquire) {
            return;
        }
        let mut text = String::new();
        said(&mut text);
        if text.contains(OWN) {
            return;
        }
        let watched = self.watched.get().map_or(&[][..], Vec::as_slice);
        let found: Vec<(String, String)> = watched
            .iter()
            .filter(|value| value.forms.iter().any(|form| text.contains(form.as_str())))
            .map(|value| (value.name.clone(), text.clone()))
            .collect();
        let mut heard = self.heard.lock();
        heard.said += 1;
        heard.found.extend(found);
    }
}

/// Writes each field it is given as `name=value`.
struct Fields<'a>(&'a mut String);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        write!(self.0, " {}={value:?}", field.name()).expect("a string takes what is written");
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        write!(self.0, " {}={value}", field.name()).expect("a string takes what is written");
    }
}

/// The `tracing` subscriber of the whole process: every callsite, at every level.
struct Traced;

impl Subscriber for Traced {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::always()
    }

    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::TRACE)
    }

    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        SINK.hear(|text| {
            let meta = attributes.metadata();
            write!(text, "span {} {}", meta.target(), meta.name())
                .expect("a string takes what is written");
            attributes.record(&mut Fields(text));
        });
        // Ids start at one: zero is no span's.
        Id::from_u64(SINK.spans.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        SINK.hear(|text| {
            write!(text, "span {}", span.into_u64()).expect("a string takes what is written");
            values.record(&mut Fields(text));
        });
    }

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        SINK.hear(|text| {
            let meta = event.metadata();
            write!(text, "{} {}", meta.level(), meta.target())
                .expect("a string takes what is written");
            event.record(&mut Fields(text));
        });
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// The `log` logger of the whole process, at every level.
struct Logged;

impl log::Log for Logged {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        SINK.hear(|text| {
            write!(
                text,
                "{} {} {}",
                record.level(),
                record.target(),
                record.args()
            )
            .expect("a string takes what is written");
        });
    }

    fn flush(&self) {}
}

static LOGGED: Logged = Logged;

/// Makes the sink the process's `tracing` subscriber and `log` logger, watching for `watched`,
/// and starts it listening: once a process, as a process has one of each.
///
/// # Panics
///
/// Where the process has a subscriber or a logger already, which would hear in its place.
pub(super) fn install(watched: Vec<Watched>) {
    assert!(
        SINK.watched.set(watched).is_ok(),
        "the sink is installed once a process"
    );
    tracing::subscriber::set_global_default(Traced)
        .expect("no other tracing subscriber is the process's");
    log::set_logger(&LOGGED).expect("no other logger is the process's");
    log::set_max_level(log::LevelFilter::Trace);
    SINK.listening.store(true, Ordering::Release);
}

/// Has the sink hear what the process's panic hook is shown, as `panic` and the panic, then call
/// the hook it replaces.
///
/// A host wraps the process's panic hook where it first runs an in-process connector's code in
/// its guard, so that the hook is shown such a panic only scrubbed of the secrets the connector
/// was sent; a hook installed after that is shown each panic as it was raised. So this runs
/// before any connector's code does, the first thing the scan does: nextest runs each test in a
/// process of its own, so no other test's has run here.
pub(super) fn hear_panics() {
    let shown = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        SINK.hear(|text| write!(text, "panic {info}").expect("a string takes what is written"));
        shown(info);
    }));
}

/// `work`, and what the process traced and logged since the last work ended, as it ran among it.
///
/// `work` waits on the heap: a pipeline's build and run are futures of many kilobytes.
pub(super) fn hearing<F: Future>(work: F) -> impl Future<Output = (F::Output, Heard)> {
    let work = Box::pin(work);
    async move {
        let done = work.await;
        (done, mem::take(&mut *SINK.heard.lock()))
    }
}

/// Waits, ten seconds at most, until the watched value `name` has been heard since the last work
/// ended, in a record that holds `within`; whether it was.
pub(super) async fn heard(name: &str, within: &str) -> bool {
    for _ in 0..1_000 {
        let found = (SINK.heard.lock().found.iter())
            .any(|(found, record)| found == name && record.contains(within));
        if found {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// Stops listening, and what was heard since the last work ended.
pub(super) fn finish() -> Heard {
    SINK.listening.store(false, Ordering::Release);
    mem::take(&mut *SINK.heard.lock())
}
