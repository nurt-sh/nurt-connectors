//! The arguments the runtime's `run` starts a server's container with.

use super::{Container, LABEL, Launching, Purpose, START_SCRIPT, TMPFS_DIRECTORY, TMPFS_MOUNT};

/// Bytes: the most of `/dev/shm` a server's container holds, 1 GiB, or a quarter of its memory
/// limit where that is less.
///
/// Postgres keeps its dynamic shared memory there: the cumulative statistics of every table of
/// every database, and what a parallel query shares. The runtime's default of 64 MiB filled on a
/// server one long run reused, at about two thousand databases (`53100`, "could not resize shared
/// memory segment"), and failed every test after. Each test's database is dropped as the test
/// ends, so their statistics no longer pile up; this is the room left for those of the tests that
/// run at once and their parallel queries. The pages count against the memory limit as they are
/// written, so it is kept to a quarter of it.
const SHM_BYTES: u64 = 1 << 30;

/// The arguments the runtime's `run` starts the container with, publishing the server on `port`;
/// the container takes the superuser's password from the runtime's own `POSTGRES_PASSWORD`.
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
    let (tmpfs, script) = match launching.purpose {
        Purpose::Tmpfs { bytes } => (
            Some(format!("{TMPFS_MOUNT}:size={bytes}")),
            format!(
                "install -d -m 700 -o postgres -g postgres {TMPFS_DIRECTORY} && {START_SCRIPT}"
            ),
        ),
        Purpose::Test | Purpose::Certificates | Purpose::Bench => (None, START_SCRIPT.to_owned()),
    };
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
    for setting in launching.settings {
        arguments.extend(["-c", setting]);
    }
    arguments.into_iter().map(str::to_owned).collect()
}
