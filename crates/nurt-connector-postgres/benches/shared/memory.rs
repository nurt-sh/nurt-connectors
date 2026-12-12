//! What the cases hold of memory: the server's, sampled from its container's cgroup while a run
//! loads or reads, and this process's peak, as the kernel counts its resident set; and the CPU
//! time this process takes.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use connectors_testkit::bench::Memory;
use tokio::task::JoinHandle;
use tokio::time::{self, MissedTickBehavior};

/// How often the server's memory is sampled while a run loads or reads.
pub(crate) const SAMPLED_EVERY: Duration = Duration::from_millis(10);

/// The server's memory, sampled every [`SAMPLED_EVERY`] until it is stopped.
pub(crate) struct Sampling {
    memory: Memory,
    /// The most any sample read, zero before one did.
    most: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Sampling {
    /// Starts sampling what `memory` says the server holds, from a task of the current runtime.
    pub(crate) fn start(memory: &Memory) -> Self {
        let most = Arc::new(AtomicU64::new(0));
        sample(memory, &most);
        let task = tokio::spawn(sampling(memory.clone(), Arc::clone(&most)));
        Self {
            memory: memory.clone(),
            most,
            task,
        }
    }

    /// Stops sampling, after one sample more; the most the server held in any sample, none where
    /// no sample could be read.
    pub(crate) async fn stop(self) -> Option<u64> {
        self.task.abort();
        // The task ends cancelled, which is what was asked of it.
        self.task.await.ok();
        sample(&self.memory, &self.most);
        Some(self.most.load(Ordering::Relaxed)).filter(|most| *most > 0)
    }
}

async fn sampling(memory: Memory, most: Arc<AtomicU64>) {
    let mut every = time::interval(SAMPLED_EVERY);
    every.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        sample(&memory, &most);
    }
}

/// Reads what the server holds, and keeps it in `most` where it is more than `most` holds.
fn sample(memory: &Memory, most: &AtomicU64) {
    if let Ok(held) = memory.held() {
        most.fetch_max(held, Ordering::Relaxed);
    }
}

/// This process's peak resident set since it began or was last [reset](reset_peak), in bytes, as
/// `/proc/self/status` says it (`VmHWM`); none where it does not.
pub(crate) fn peak_resident() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?;
    let kib: u64 = peak.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1 << 10)
}

/// The CPU time this process has taken, its threads' in user and kernel mode together, as
/// `/proc/self/stat` counts it in ticks of a hundredth of a second (`utime` and `stime`); none
/// where it does not.
pub(crate) fn cpu_time() -> Option<Duration> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;
    // The fields after the command's name, which is in parentheses and may hold spaces.
    let (_, after) = stat.rsplit_once(')')?;
    let fields: Vec<&str> = after.split_whitespace().collect();
    let tick = |index: usize| fields.get(index)?.parse::<u64>().ok();
    let ticks = tick(11)?.checked_add(tick(12)?)?;
    Some(Duration::from_millis(ticks.checked_mul(10)?))
}

/// Starts this process's peak resident set again from what it holds now, as writing `5` to
/// `/proc/self/clear_refs` does; whether it did.
pub(crate) fn reset_peak() -> bool {
    fs::write("/proc/self/clear_refs", "5").is_ok()
}
