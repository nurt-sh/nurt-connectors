use super::*;

#[test]
fn a_run_s_bytes_time_and_rate_are_masked_and_its_spacing_is_not_compared() {
    let shown = [
        "✓ Succeeded  alpha-load",
        "  1,000 rows · 62.50 KiB · 1 commit · 0.3s · 3.3k rows/s",
        "",
        "  STREAM   ROWS    BYTES       COMMITS",
        "  orders   1,000   62.50 KiB   1",
        "",
    ];
    let printed = [
        "✓ Succeeded  alpha-load",
        "  1,000 rows · 960 B · 1 commit · 1m 5s · 80.0k rows/s",
        "",
        "  STREAM   ROWS    BYTES   COMMITS",
        "  orders   1,000   960 B   1",
    ];
    assert_eq!(compared(shown, true), compared(printed, true));
    assert_eq!(
        compared(printed, true)[1],
        "1,000 rows · <bytes> · 1 commit · <time> · <rate>"
    );
    assert_ne!(compared(shown, false), compared(printed, false));
}

#[test]
fn each_form_of_a_duration_is_masked_whole() {
    for duration in ["0s", "0.1s", "12s", "59.9s", "1m 5s", "1h 2m 5s"] {
        let line = format!("  1 commit · {duration} · 150 rows/s");
        assert_eq!(
            compared([line.as_str()], true),
            ["1 commit · <time> · <rate>"],
            "{duration}"
        );
    }
    // The command line prints no duration in milliseconds.
    assert_eq!(compared(["148.3ms"], true), ["148.3ms"]);
}

#[test]
fn what_differs_besides_is_compared() {
    let shown = ["  1,000 rows · 62.50 KiB · 1 commit · 0.3s"];
    let printed = ["  1,010 rows · 62.50 KiB · 1 commit · 0.3s"];
    assert_ne!(compared(shown, true), compared(printed, true));
    let commits = ["  1,000 rows · 62.50 KiB · 2 commits · 0.3s"];
    assert_ne!(compared(shown, true), compared(commits, true));
}

#[tokio::test]
async fn a_command_prints_on_a_terminal_and_its_errors_apart() {
    let mut command = Command::new("sh");
    command.args(["-c", "test -t 1 && echo terminal; echo apart >&2"]);
    let ended = run(command, Duration::from_secs(30)).await.unwrap();
    assert!(ended.status.success());
    assert_eq!(ended.stdout, "terminal\n");
    assert_eq!(ended.stderr, "apart\n");
}
