//! Where a server's container stands: alone on the runtime's default network, or one of a pair,
//! a primary and a standby that streams from it, on the pair's network.
//!
//! A pair's place adds the settings replication needs, and a standby's the copy of its primary's
//! data it starts from.

use super::START_SCRIPT;

/// The physical slot a pair's standby streams from, on its primary, and its name for the stream,
/// as `pg_stat_replication` shows it.
pub(crate) const STANDBY_SLOT: &str = "nurt_standby";

/// The major from which a standby keeps the primary's failover slots synchronized, and a primary
/// waits for its standby to have what a logical slot sends.
const SLOT_SYNC_MAJOR: u32 = 17;

/// Where a server's container stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// Alone, on the runtime's default network.
    Alone,
    /// A pair's primary, on the network named, where its standby reaches it by its container's
    /// name.
    Primary { network: String },
    /// A pair's standby, on the network named: as it first starts, it copies the data of the
    /// primary whose container is named `primary`, then streams from it, through
    /// [`STANDBY_SLOT`].
    Standby { network: String, primary: String },
}

impl Place {
    /// The settings a server of a major `major` runs with in this place, beyond its image's
    /// defaults: `purpose`'s, and what its place in a pair needs.
    ///
    /// Both of a pair decode logically, so a slot made on the primary is one the standby can
    /// keep; both run with `purpose`'s settings, so the standby's limits, its connections, its
    /// senders, its slots and its prepared transactions among them, are the primary's, as a
    /// standby's must be at least. The standby sends its oldest snapshot to the primary, so no
    /// vacuum there removes a row one of its reads holds, and needs a `dbname` in
    /// `primary_conninfo` for its slots' synchronization. From 17 the standby keeps the primary's
    /// failover slots synchronized, and the primary sends a logical slot nothing its standby has
    /// not received.
    pub(super) fn settings(&self, purpose: &[&str], major: u32) -> Vec<String> {
        let mut settings: Vec<String> = purpose.iter().map(|&setting| setting.to_owned()).collect();
        let synchronized = major >= SLOT_SYNC_MAJOR;
        match self {
            Self::Alone => {}
            Self::Primary { .. } => {
                settings.push("wal_level=logical".to_owned());
                if synchronized {
                    settings.push(format!("synchronized_standby_slots={STANDBY_SLOT}"));
                }
            }
            Self::Standby { primary, .. } => {
                settings.extend([
                    "wal_level=logical".to_owned(),
                    "hot_standby=on".to_owned(),
                    "hot_standby_feedback=on".to_owned(),
                    format!(
                        "primary_conninfo=host={primary} port=5432 user=postgres \
                         dbname=postgres application_name={STANDBY_SLOT}"
                    ),
                    format!("primary_slot_name={STANDBY_SLOT}"),
                ]);
                if synchronized {
                    settings.push("sync_replication_slots=on".to_owned());
                }
            }
        }
        settings
    }

    /// The network the container is started on, where it is not the runtime's default.
    pub(super) fn network(&self) -> Option<&str> {
        match self {
            Self::Alone => None,
            Self::Primary { network } | Self::Standby { network, .. } => Some(network),
        }
    }

    /// What the container's shell runs before [`START_SCRIPT`]: a standby's copy of its
    /// primary's data, where its data directory holds none yet, which marks it a standby; nothing
    /// for any other place.
    ///
    /// The copy runs as the `postgres` user, as the server does, into the image's data
    /// directory, and logs in as the superuser with the password in its environment. A standby
    /// started again, as by a crash, holds its data, and a promoted one has dropped its mark: so
    /// the copy, and the mark with it, are made once.
    pub(super) fn script(&self) -> String {
        let Self::Standby { primary, .. } = self else {
            return START_SCRIPT.to_owned();
        };
        format!(
            "install -d -m 700 -o postgres -g postgres \"$PGDATA\" \
             && {{ [ -s \"$PGDATA/PG_VERSION\" ] \
             || {{ gosu postgres pg_basebackup --host={primary} --port=5432 \
             --username=postgres --no-password --pgdata=\"$PGDATA\" --wal-method=stream \
             --slot={STANDBY_SLOT} --checkpoint=fast \
             && gosu postgres touch \"$PGDATA/standby.signal\"; }}; }} \
             && {START_SCRIPT}"
        )
    }
}
