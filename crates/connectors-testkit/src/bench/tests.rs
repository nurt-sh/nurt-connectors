use super::memory::value;
use crate::Postgres;

/// What `SHOW` prints of each of the bench settings.
const SHOWN: [(&str, &str); 3] = [
    ("fsync", "on"),
    ("synchronous_commit", "on"),
    ("shared_buffers", "1GB"),
];

#[tokio::test]
async fn a_bench_server_syncs_keeps_its_data_on_a_volume_and_removes_it() {
    let Some(postgres) = Postgres::bench().await else {
        return;
    };
    let database = postgres.database().await;
    let admin = database.admin().await;
    for (setting, value) in SHOWN {
        let row = admin
            .query_one(&format!("SHOW {setting}"), &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), value, "{setting}");
    }
    let volume = postgres
        .volume()
        .expect("a bench server's data is on a named volume")
        .to_owned();
    let holder = postgres
        .ask_runtime(&[
            "ps",
            "--filter",
            &format!("volume={volume}"),
            "--format",
            "{{.Names}}",
        ])
        .await
        .expect("the runtime lists its containers");
    let format =
        "{{range .Mounts}}{{if eq .Type \"volume\"}}{{.Name}} {{.Destination}};{{end}}{{end}}";
    let mounts = postgres
        .ask_runtime(&["inspect", "--format", format, holder.trim()])
        .await
        .expect("the runtime shows the container");
    let row = admin.query_one("SHOW data_directory", &[]).await.unwrap();
    let data: String = row.get(0);
    let (named, mounted) = mounts
        .trim()
        .trim_end_matches(';')
        .split_once(' ')
        .expect("one volume, the named one");
    assert_eq!(named, volume, "the only volume is the named one: {mounts}");
    assert!(
        data.starts_with(mounted),
        "the data, at {data}, is on the volume, at {mounted}"
    );
    drop(admin);
    postgres.remove().await;
    assert_eq!(
        postgres.ask_runtime(&["volume", "inspect", &volume]).await,
        None,
        "the volume goes with the server"
    );
}

#[tokio::test]
async fn a_copy_holds_what_its_template_holds_and_its_role_reaches_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let template = postgres.database().await;
    let (client, connection) = tokio_postgres::Config::new()
        .host(&template.host)
        .port(template.port)
        .dbname(&template.name)
        .user(&template.user)
        .password(&template.password)
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let driven = tokio::spawn(connection);
    client
        .batch_execute("CREATE TABLE kept (n integer); INSERT INTO kept VALUES (1), (2)")
        .await
        .unwrap();
    drop(client);
    driven.await.unwrap().unwrap();
    let copy = postgres.copy(&template).await;
    assert_ne!(copy.name, template.name);
    assert_eq!(copy.user, template.user);
    let (client, connection) = tokio_postgres::Config::new()
        .host(&copy.host)
        .port(copy.port)
        .dbname(&copy.name)
        .user(&copy.user)
        .password(&copy.password)
        .connect(tokio_postgres::NoTls)
        .await
        .expect("the template's role reaches the copy");
    tokio::spawn(connection);
    client
        .execute("INSERT INTO kept VALUES (3)", &[])
        .await
        .unwrap();
    let row = client
        .query_one("SELECT count(*) FROM kept", &[])
        .await
        .unwrap();
    assert_eq!(
        row.get::<_, i64>(0),
        3,
        "the copy holds the template's rows"
    );
    postgres.checkpoint().await;
    postgres.discard(&copy).await;
    let row = template
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_database WHERE datname = $1",
            &[&copy.name],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0, "a discarded copy is gone");
}

#[test]
fn a_cgroup_file_is_read_by_its_keys() {
    let stat = "anon 4096\nanon_thp 0\nfile 77\nshmem 1024\nshmem_thp 0\n";
    assert_eq!(value(stat, "anon").unwrap(), 4096);
    assert_eq!(value(stat, "shmem").unwrap(), 1024);
    let events = "low 0\nhigh 0\nmax 12\noom 1\noom_kill 1\noom_group_kill 0\n";
    assert_eq!(value(events, "max").unwrap(), 12);
    assert_eq!(value(events, "oom_kill").unwrap(), 1);
    let missing = value(stat, "kernel").unwrap_err().to_string();
    assert!(missing.contains("kernel"), "{missing}");
    let garbled = value("anon many\n", "anon").unwrap_err().to_string();
    assert!(garbled.contains("many"), "{garbled}");
}
