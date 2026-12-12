//! The cases: the source reading the table whole or in ranges of its key, at each knob its rules
//! weigh, and the same statements run bare beside each.

use std::env;
use std::num::NonZeroU64;

use criterion::BenchmarkId;
use nurt_connector_postgres::PostgresSourceConfig;
use nurt_connector_postgres::bench::RANGE_BYTES;
use serde_json::json;

/// The batch size of the source's configuration, its default, at which every case but those of
/// the batch-size sweep reads.
pub(crate) const BATCH_ROWS: u32 = 65_536;

/// The readers of the source's configuration, its default, at which every ranged case but those
/// of the readers sweep reads.
pub(crate) const READERS: u16 = 4;

/// The batch sizes the batch-size rule weighs, the default among them.
const BATCH_SIZES: [u32; 3] = [8_192, 16_384, BATCH_ROWS];

/// The readers the readers rule weighs beside the default.
const OTHER_READERS: [u16; 2] = [2, 8];

/// The range sizes the range-size rule weighs, in MiB, each with the ranges a plan of the timed
/// table splits it in, every count a multiple of the readers it is read at: the default, 32 MiB,
/// first.
pub(crate) const RANGE_SIZES: [(u64, usize); 3] = [(32, 8), (16, 16), (64, 4)];

/// How a case reads the table: in one partition, or in the ranges a range size splits it in, by
/// so many readers at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Shape {
    /// One partition, `whole:<tag>`: a range at least the table's bytes.
    Whole,
    /// The ranges of a range of `mib` MiB, read by `readers` connections at once.
    Ranges { mib: u64, readers: u16 },
}

impl Shape {
    /// The bytes of a range the source splits the table by: `whole` reads it by a range larger
    /// than any table, and the ranged cases by their own size, a twentieth of it as a test, whose
    /// table holds a twentieth of the rows, so each plans the ranges it plans when timed.
    pub(crate) fn range_bytes(self, scale: u64) -> NonZeroU64 {
        match self {
            Self::Whole => NonZeroU64::MAX,
            Self::Ranges { mib, .. } => {
                NonZeroU64::new((mib << 20) / scale).expect("a range of some bytes")
            }
        }
    }

    /// The partitions a plan names: one for `whole`, and for a ranged case the ranges its size
    /// splits the table in.
    pub(crate) fn partitions(self) -> usize {
        match self {
            Self::Whole => 1,
            Self::Ranges { mib, .. } => RANGE_SIZES
                .iter()
                .find_map(|(size, ranges)| (*size == mib).then_some(*ranges))
                .expect("a range size the rules weigh"),
        }
    }

    /// The connections a case reads with at once: the source's pool, or the bare clients.
    pub(crate) fn readers(self) -> u16 {
        match self {
            Self::Whole => READERS,
            Self::Ranges { readers, .. } => readers,
        }
    }

    /// The bare clients its baseline reads with: one for `whole`, whose one partition no second
    /// connection reads.
    pub(crate) fn clients(self) -> usize {
        match self {
            Self::Whole => 1,
            Self::Ranges { readers, .. } => usize::from(readers),
        }
    }

    /// Its name, as a case's names it after what it reads.
    fn named(self) -> String {
        match self {
            Self::Whole => String::new(),
            Self::Ranges { mib, readers } => format!("{mib}MiB/{readers}"),
        }
    }
}

/// A case: the source reading as its shape says, its batches of so many rows at most, or the same
/// statements run bare.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Case {
    /// The source, through the engine's own calls.
    Source { shape: Shape, batch_rows: u32 },
    /// The statements the source sends, run bare: the baseline of every source case of its shape.
    Bare(Shape),
}

impl Case {
    /// Its name within the group: what it does, then what it reads with, where it says more:
    /// `whole/<batch rows>`, `ranges/<MiB>MiB/<readers>/<batch rows>`, `bare-whole` and
    /// `bare-ranges/<MiB>MiB/<readers>`.
    fn name(self) -> (&'static str, Option<String>) {
        match self {
            Self::Source {
                shape: Shape::Whole,
                batch_rows,
            } => ("whole", Some(batch_rows.to_string())),
            Self::Source { shape, batch_rows } => {
                ("ranges", Some(format!("{}/{batch_rows}", shape.named())))
            }
            Self::Bare(Shape::Whole) => ("bare-whole", None),
            Self::Bare(shape) => ("bare-ranges", Some(shape.named())),
        }
    }

    /// Its id within the group, as [`Case::name`] names it.
    pub(crate) fn id(self) -> BenchmarkId {
        match self.name() {
            (function, Some(parameter)) => BenchmarkId::new(function, parameter),
            (function, None) => BenchmarkId::from_parameter(function),
        }
    }

    /// Its name as a run prints it: the group, then its id.
    pub(crate) fn printed(self) -> String {
        match self.name() {
            (function, Some(parameter)) => format!("snapshot/{function}/{parameter}"),
            (function, None) => format!("snapshot/{function}"),
        }
    }

    /// What it reads.
    pub(crate) const fn shape(self) -> Shape {
        match self {
            Self::Source { shape, .. } | Self::Bare(shape) => shape,
        }
    }

    /// Its bare baseline, where it is a source case.
    pub(crate) const fn baseline(self) -> Option<Self> {
        match self {
            Self::Source { shape, .. } => Some(Self::Bare(shape)),
            Self::Bare(_) => None,
        }
    }
}

/// The variable that names a set of other defaults, `<batch_rows>,<readers>,<MiB>`, each a
/// candidate of its rule, whose cases the bench adds beside the sweeps: what the rule for two or
/// more moved defaults reads.
pub(crate) const DEFAULTS: &str = "NURT_POSTGRES_BENCH_SOURCE_DEFAULTS";

/// A set of defaults: a batch size, readers and a range size in MiB, each a candidate of its rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Defaults {
    batch_rows: u32,
    readers: u16,
    mib: u64,
}

impl Defaults {
    /// The set `named` names, `<batch_rows>,<readers>,<MiB>`; none where it is no such set, or
    /// names a value no rule weighs.
    fn parse(named: &str) -> Option<Self> {
        let mut parts = named.split(',');
        let defaults = Self {
            batch_rows: parts.next()?.trim().parse().ok()?,
            readers: parts.next()?.trim().parse().ok()?,
            mib: parts.next()?.trim().parse().ok()?,
        };
        let weighed = BATCH_SIZES.contains(&defaults.batch_rows)
            && (defaults.readers == READERS || OTHER_READERS.contains(&defaults.readers))
            && RANGE_SIZES.iter().any(|(mib, _)| *mib == defaults.mib);
        (parts.next().is_none() && weighed).then_some(defaults)
    }

    /// The cases its set reads: `whole` and `ranges` at it, each beside its bare case.
    fn cases(self) -> [Case; 4] {
        let ranges = Shape::Ranges {
            mib: self.mib,
            readers: self.readers,
        };
        let batch_rows = self.batch_rows;
        [
            Case::Source {
                shape: Shape::Whole,
                batch_rows,
            },
            Case::Bare(Shape::Whole),
            Case::Source {
                shape: ranges,
                batch_rows,
            },
            Case::Bare(ranges),
        ]
    }
}

/// What the list of the cases is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listing {
    /// [`DEFAULTS`] and [`ORDER`] alone, as a timed round reads them.
    Named,
    /// The same, the cases run once each as tests, [`CHECKED_DEFAULTS`] and [`CHECKED_ORDER`]
    /// standing in for either that is unset.
    Checked,
}

/// What a run of the cases as tests stands in for [`DEFAULTS`] with, where it is unset: a set of
/// other defaults, read by the parse a set a timed round names is read by, so the cases a set
/// adds run as tests.
const CHECKED_DEFAULTS: &str = "8192,2,16";

/// What a run of the cases as tests stands in for [`ORDER`] with, where it is unset: every case in
/// reverse, as the second round of a pair lists them.
const CHECKED_ORDER: &str = "reverse";

/// The set of other defaults [`DEFAULTS`] names, or, where it is unset and `listing` is
/// [`Listing::Checked`], that of [`CHECKED_DEFAULTS`].
///
/// # Panics
///
/// Where it names no set of the rules' candidates, so the bench stops before any case runs.
fn defaults(listing: Listing) -> Option<Defaults> {
    let named = match env::var(DEFAULTS) {
        Ok(named) => named,
        Err(_) if listing == Listing::Checked => CHECKED_DEFAULTS.to_owned(),
        Err(_) => return None,
    };
    let defaults = Defaults::parse(&named).unwrap_or_else(|| {
        panic!(
            "{DEFAULTS} must name a set of defaults, <batch_rows>,<readers>,<MiB>, each a \
             candidate of its rule: batch rows of 8192, 16384 or 65536, readers 2, 4 or 8, and a \
             range of 16, 32 or 64 MiB; it names {named:?}"
        )
    });
    Some(defaults)
}

/// The variable that, set to `reverse`, runs the cases in reverse order, as the second of a pair
/// of rounds runs them, so a drift within a round falls on other knobs in each.
pub(crate) const ORDER: &str = "NURT_POSTGRES_BENCH_SOURCE_ORDER";

/// Whether [`ORDER`] asks for the cases in reverse order, or, where it is unset and `listing` is
/// [`Listing::Checked`], [`CHECKED_ORDER`] does.
///
/// # Panics
///
/// Where it is set to anything but `reverse`, so the bench stops before any case runs.
fn reversed(listing: Listing) -> bool {
    let order = match env::var(ORDER) {
        Ok(order) => order,
        Err(_) if listing == Listing::Checked => CHECKED_ORDER.to_owned(),
        Err(_) => return false,
    };
    assert!(
        order == "reverse",
        "{ORDER} must be reverse, or be unset; it is {order:?}"
    );
    true
}

/// The cases, in the order [`ORDER`] asks for, each sweep's around the defaults, then, where
/// [`DEFAULTS`] names a set of other defaults, that set's the sweeps do not hold; in their own
/// order each baseline after the first case it is the baseline of.
///
/// The variables are read as `listing` says.
///
/// # Panics
///
/// Where [`DEFAULTS`] names no set of the rules' candidates, or [`ORDER`] no order.
pub(crate) fn cases(listing: Listing) -> Vec<Case> {
    let mut cases = forward(listing);
    if reversed(listing) {
        cases.reverse();
    }
    cases
}

/// The cases in their own order, as [`cases`] lists them for `listing`.
fn forward(listing: Listing) -> Vec<Case> {
    let ranged = |mib, readers| Shape::Ranges { mib, readers };
    let default = ranged(RANGE_SIZES[0].0, READERS);
    let mut cases = Vec::new();
    for shape in [Shape::Whole, default] {
        for batch_rows in BATCH_SIZES {
            cases.push(Case::Source { shape, batch_rows });
        }
        cases.push(Case::Bare(shape));
    }
    let others = OTHER_READERS
        .map(|readers| ranged(RANGE_SIZES[0].0, readers))
        .into_iter()
        .chain(
            RANGE_SIZES[1..]
                .iter()
                .map(|(mib, _)| ranged(*mib, READERS)),
        );
    for shape in others {
        cases.push(Case::Source {
            shape,
            batch_rows: BATCH_ROWS,
        });
        cases.push(Case::Bare(shape));
    }
    let added = defaults(listing).into_iter().flat_map(Defaults::cases);
    for case in added {
        if !cases.contains(&case) {
            cases.push(case);
        }
    }
    cases
}

/// Holds the defaults the sweeps run around to the source's own: [`BATCH_ROWS`] and [`READERS`] to
/// what a configuration that names neither takes, and the default range size of [`RANGE_SIZES`] to
/// its `RANGE_BYTES`.
///
/// # Panics
///
/// Where any differs.
pub(crate) fn defaults_hold() {
    let config: PostgresSourceConfig =
        serde_json::from_value(json!({ "host": "localhost" })).expect("a configuration");
    assert_eq!(
        config.batch_rows.get(),
        BATCH_ROWS,
        "the cases' default batch size is the source's own"
    );
    assert_eq!(
        config.readers.get(),
        READERS,
        "the cases' default readers are the source's own"
    );
    assert_eq!(
        RANGE_SIZES[0].0 << 20,
        RANGE_BYTES.get(),
        "the ranged cases' default is the source's own range size"
    );
}
