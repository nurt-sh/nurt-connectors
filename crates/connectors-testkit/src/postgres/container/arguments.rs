//! The arguments the runtime's `run` starts a server's container with.

use super::{Container, LABEL, Launching, Place, Purpose, TMPFS_DIRECTORY, TMPFS_MOUNT};

/// Bytes: the most of `/dev/shm` a server's container holds, 1 GiB, or a quarter of its memory
/// limit where that is less.
///
/// Postgres keeps its dynamic shared memory there: the cumulative statistics of every table of
/// every database, and what a parallel query shares. The runtime's default of 64 MiB filled on a
/// server one long run reused, at about 2,000 databases (`53100`, "could not resize shared
/// memory segment"), and failed every test after. Each test's database is dropped as the test
/// ends, so their statistics no longer pile up; this is the room left for those of the tests that
/// run at once and their parallel queries. The pages count against the memory limit as they are
/// written, so it is kept to a quarter of it.
const SHM_BYTES: u64 = 1 << 30;

/// The arguments the runtime's `run` starts the container with, publishing the server on `port`,
/// on its place's network where it has one; the container takes the superuser's password from
/// the runtime's own `POSTGRES_PASSWORD`, and a pair's standby, which logs in to its primary as
/// that superuser, from the runtime's `PGPASSWORD` too.
pub(super) fn run_arguments(
    container: &Container,
    launching: &Launching,
    port: u16,
) -> Vec<String> {
    let mount = format!("{}:/testkit:ro,z", container.directory.display());
    let publish = format!("127.0.0.1:{port}:5432");
    let label = format!("{LABEL}={}", launching.owner);
    let memory = launching.memory.to_string();
    let shm = SHM_BYTES.min(launching.memory / 4).to_string();
    let mut arguments: Vec<&str> = vec![
        // Without `--rm`, so a container that ends while it starts keeps what it wrote until it
        // is removed, as `remove`, the watchdog and the sweep remove it.
        "run",
        "--detach",
        "--name",
        container.name.as_str(),
        "--label",
        label.as_str(),
        "--publish",
        publish.as_str(),
        "--volume",
        mount.as_str(),
        "--env",
        "POSTGRES_PASSWORD",
        // Its memory and swap together limited to its memory alone, so it has no swap: a
        // statement that takes more is killed in the container, and pages nothing of the host's
        // out.
        "--memory",
        memory.as_str(),
        "--memory-swap",
        memory.as_str(),
        "--shm-size",
        shm.as_str(),
    ];
    let volume = container
        .volume()
        .map(|volume| format!("{volume}:{}", launching.data));
    if let Some(volume) = &volume {
        arguments.extend(["--volume", volume.as_str()]);
    }
    if let Some(cores) = &launching.cores {
        arguments.extend(["--cpuset-cpus", cores.as_str()]);
    }
    if let Some(network) = launching.place.network() {
        arguments.extend(["--network", network]);
    }
    if let Place::Standby { .. } = launching.place {
        arguments.extend(["--env", "PGPASSWORD"]);
    }
    let (tmpfs, script) = started(launching);
    if let Some(tmpfs) = &tmpfs {
        arguments.extend(["--tmpfs", tmpfs.as_str()]);
    }
    arguments.extend([
        "--entrypoint",
        "sh",
        launching.image.as_str(),
        "-c",
        script.as_str(),
        "sh",
    ]);
    for setting in &launching.settings {
        arguments.extend(["-c", setting.as_str()]);
    }
    arguments.into_iter().map(str::to_owned).collect()
}

/// The tmpfs the container mounts, where its purpose gives it one, and the script its shell
/// runs: its place's, after the tmpfs's directory is made where it has one.
fn started(launching: &Launching) -> (Option<String>, String) {
    let script = launching.place.script();
    match launching.purpose {
        Purpose::Tmpfs { bytes } => (
            Some(format!("{TMPFS_MOUNT}:size={bytes}")),
            format!("install -d -m 700 -o postgres -g postgres {TMPFS_DIRECTORY} && {script}"),
        ),
        Purpose::Test | Purpose::Certificates | Purpose::Bench => (None, script),
    }
}
