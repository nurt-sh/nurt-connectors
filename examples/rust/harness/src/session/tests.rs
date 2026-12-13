use super::*;

#[test]
fn every_console_block_is_one_session_and_other_blocks_are_not_run() {
    let readme = "\
Before.

```sh
nurt connector install it
```

```console
$ cd examples/alpha/load
$ nurt run nurt.yaml \\
    --allow-network
✓ Succeeded  alpha-load

  STREAM   ROWS
```

Between.

```console
$ export ALPHA_DSN=secret
$ sqlite3 data/a.db \"SELECT 1\"
1
```
";
    let steps = steps(readme).unwrap();
    let commands: Vec<&str> = steps.iter().map(|step| step.command.as_str()).collect();
    assert_eq!(
        commands,
        [
            "cd examples/alpha/load",
            "nurt run nurt.yaml --allow-network",
            "export ALPHA_DSN=secret",
            "sqlite3 data/a.db \"SELECT 1\"",
        ]
    );
    assert!(steps[0].printed.is_empty());
    assert_eq!(
        steps[1].printed,
        ["✓ Succeeded  alpha-load", "", "  STREAM   ROWS"]
    );
    assert_eq!(steps[3].printed, ["1"]);
    assert_eq!(steps[2].named(), "export ALPHA_DSN=…");
}

#[test]
fn a_block_that_prints_before_a_command_or_never_closes_is_refused() {
    let early = "```console\nprinted\n$ nurt run nurt.yaml\n```\n";
    assert!(steps(early).is_err());
    let open = "```console\n$ nurt run nurt.yaml\n";
    assert!(steps(open).is_err());
    let cut = "```console\n$ nurt run nurt.yaml \\\n```\n";
    assert!(steps(cut).is_err());
    assert!(steps("no blocks here\n").is_err());
}
