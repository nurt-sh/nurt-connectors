use super::*;

#[test]
fn each_command_of_the_closed_set_is_read() {
    assert_eq!(
        parse("cd examples/alpha/load").unwrap(),
        Command::Cd("examples/alpha/load".to_owned())
    );
    assert_eq!(
        parse("docker compose up --detach --wait").unwrap(),
        Command::Up
    );
    assert_eq!(
        parse("docker compose down --volumes").unwrap(),
        Command::Down
    );
    assert_eq!(
        parse("export ALPHA_DSN=postgres://a:b@c:1/d").unwrap(),
        Command::Export {
            name: "ALPHA_DSN".to_owned(),
            value: "postgres://a:b@c:1/d".to_owned()
        }
    );
    assert_eq!(
        parse("rm -rf data").unwrap(),
        Command::Remove("data".to_owned())
    );
    assert_eq!(
        parse("mkdir -m 700 data").unwrap(),
        Command::MakeDirectory("data".to_owned())
    );
    assert_eq!(
        parse("sqlite3 data/a.db \"SELECT count(*) FROM t\"").unwrap(),
        Command::Sqlite {
            path: "data/a.db".to_owned(),
            sql: "SELECT count(*) FROM t".to_owned()
        }
    );
    assert_eq!(
        parse("nurt run nurt.yaml --allow-write data").unwrap(),
        Command::Nurt(
            ["run", "nurt.yaml", "--allow-write", "data"]
                .map(str::to_owned)
                .to_vec()
        )
    );
}

#[test]
fn a_psql_runs_each_statement_or_a_file_quietly() {
    let Command::Psql(statements) =
        parse("docker compose exec postgres psql -q -U u -d d -c \"SELECT 1 || 2\" -c 'SELECT 3'")
            .unwrap()
    else {
        panic!("a psql");
    };
    assert_eq!(statements.statements, ["SELECT 1 || 2", "SELECT 3"]);
    assert_eq!(
        (statements.user.as_str(), statements.database.as_str()),
        ("u", "d")
    );
    assert!(statements.quiet && !statements.rows && statements.file.is_none());
    let Command::Psql(file) =
        parse("docker compose exec -T postgres psql -qtA -v ON_ERROR_STOP=1 -U u -d d < c.sql")
            .unwrap()
    else {
        panic!("a psql");
    };
    assert_eq!(file.file.as_deref(), Some("c.sql"));
    assert!(file.quiet && file.rows && file.stops);
}

#[test]
fn a_command_outside_the_set_is_refused() {
    for refused in [
        "nurt run nurt.yaml | tee log",
        "nurt run nurt.yaml > out",
        "echo $HOME",
        "nurt run \"$HOME/nurt.yaml\"",
        "nurt run nurt.yaml --allow-write \"$PWD/data\"",
        "mkdir -m 700 $PWD/data",
        "rm -rf /",
        "rm -rf ../data",
        "mkdir data",
        "docker compose up",
        "docker compose exec postgres psql -U u -d d -c 'SELECT 1'",
        "docker compose exec postgres psql -q -U u -d d < c.sql",
        "docker compose exec postgres psql -q -U u -d d < c.sql -c 'SELECT 1'",
        "docker compose exec postgres psql -q -x -U u -d d -c 'SELECT 1'",
        "docker compose exec other psql -q -U u -d d -c 'SELECT 1'",
        "curl https://example.com",
        "nurt run 'unclosed",
    ] {
        assert!(parse(refused).is_err(), "{refused}");
    }
}
