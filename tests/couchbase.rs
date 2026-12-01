//! Tests against a real Couchbase Server (the official image, Community Edition 8.0.2).
//!
//! They need `SPELAION_TEST_COUCHBASE=host:port` (the Query Service) and, for TLS,
//! `SPELAION_TEST_COUCHBASE_TLS=host:port` (HTTPS with a certificate for
//! `couchbase.spelaion.test` signed by `testing/keys/ca.crt`). User `Administrator`, password
//! `spelaion`, bucket `spelaion`. Locally: `ci/services.sh` and
//! `SPELAION_TEST_COUCHBASE=127.0.0.1:18093 SPELAION_TEST_COUCHBASE_TLS=127.0.0.1:18443 cargo test`.
//! Without the variables they are skipped with a notice, which does not count as tested.
//!
//! Each test works in a scope of its own of the `spelaion` bucket, so they can run at once.

use std::path::PathBuf;
use std::time::Duration;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use futures_util::{StreamExt, TryStreamExt};
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, Secret, TlsMode,
};
use spelaion_driver_couchbase::CouchbaseDriver;

fn addr(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("port")))
}

fn params(host: String, port: u16) -> ConnectParams {
    ConnectParams {
        host,
        port,
        user: "Administrator".into(),
        password: Some(Secret::new("spelaion")),
        database: "spelaion".into(),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

async fn connect() -> Option<Box<dyn Connection>> {
    let (host, port) = addr("SPELAION_TEST_COUCHBASE")?;
    Some(
        CouchbaseDriver
            .connect(&params(host, port))
            .await
            .expect("connects"),
    )
}

async fn run(conn: &dyn Connection, statement: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(statement, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// Runs statements whose results are not looked at.
async fn setup(conn: &dyn Connection, statements: &[&str]) {
    for statement in statements {
        run(conn, statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// The scope this test run works in: a new one, as the Query Service keeps reading a dropped
/// collection for a while when one of the same name is created again.
fn run_scope() -> String {
    format!("run{}", std::process::id())
}

/// A new, empty collection `name` in this run's scope of the `spelaion` bucket, as a keyspace.
/// The scopes earlier runs left are dropped. The Query Service sees a new collection only a
/// moment after it is created, so this waits until it answers.
async fn collection(conn: &dyn Connection, name: &str) -> String {
    let scope = run_scope();
    let (header, batches) = result(
        conn,
        "SELECT RAW s.name FROM system:scopes AS s WHERE s.`bucket` = 'spelaion' AND s.name LIKE 'run%'",
    )
    .await;
    if let Some(batch) = batches.first() {
        for row in 0..batch.num_rows() {
            let old = text(batch, position(&header, "value"), row);
            if !old.starts_with(&scope) {
                // Another run's, perhaps dropped by a test running beside this one already.
                let _ = run(conn, &format!("DROP SCOPE IF EXISTS spelaion.`{old}`")).await;
            }
        }
    }
    let keyspace = format!("spelaion.{scope}.{name}");
    setup(
        conn,
        &[
            &format!("CREATE SCOPE IF NOT EXISTS spelaion.{scope}"),
            &format!("CREATE COLLECTION {keyspace}"),
        ],
    )
    .await;
    wait_for(conn, &keyspace).await;
    // A read sees the writes before it only through an index: a sequential scan, which a
    // collection without one is read by, sees them a moment later, whatever the consistency.
    setup(conn, &[&format!("CREATE PRIMARY INDEX ON {keyspace}")]).await;
    keyspace
}

/// Waits until the Query Service reads `keyspace`.
async fn wait_for(conn: &dyn Connection, keyspace: &str) {
    let probe = format!("SELECT RAW 1 FROM {keyspace} LIMIT 1");
    for _ in 0..120 {
        if run(conn, &probe).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the Query Service never saw {keyspace}");
}

/// The result's columns (name, logical type, native type) and its batches.
async fn result(
    conn: &dyn Connection,
    statement: &str,
) -> (
    Vec<(String, LogicalType, String)>,
    Vec<arrow::array::RecordBatch>,
) {
    let events = run(conn, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let mut header = Vec::new();
    let mut batches = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                header = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical, c.native_type.clone()))
                    .collect();
            }
            ExecEvent::Batch(batch) => batches.push(batch),
            _ => {}
        }
    }
    (header, batches)
}

fn text(batch: &arrow::array::RecordBatch, column: usize, row: usize) -> String {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a text column")
        .value(row)
        .to_string()
}

fn position(header: &[(String, LogicalType, String)], name: &str) -> usize {
    header
        .iter()
        .position(|(n, _, _)| n == name)
        .unwrap_or_else(|| panic!("no column {name} in {header:?}"))
}

#[tokio::test]
async fn value_zoo() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let animals = collection(conn, "animals").await;
    setup(
        conn,
        &[&format!(r#"INSERT INTO {animals} (KEY, VALUE) VALUES
            ("a1", {{"name": "ñandú 🐦", "n": 9007199254740993, "f": 1.5, "big": 123456789012345678901234567890, "yes": true, "nothing": null, "tags": ["a", 1], "where": {{"lat": 1.25}}}}),
            ("a2", {{"name": "Bob", "n": -2, "f": 2, "yes": false}})"#)],
    )
    .await;
    let (header, batches) = result(
        conn,
        &format!("SELECT META(d).id AS id, d.* FROM {animals} AS d ORDER BY META(d).id"),
    )
    .await;
    let types: Vec<(&str, LogicalType, &str)> = header
        .iter()
        .map(|(n, l, t)| (n.as_str(), *l, t.as_str()))
        .collect();
    // The fields of each document as the server sent them, the absent ones null.
    for (name, logical, native) in [
        ("id", LogicalType::Text, "string"),
        ("name", LogicalType::Text, "string"),
        ("n", LogicalType::Int, "number"),
        ("f", LogicalType::Float, "number"),
        // Past 64 bits: the number as the server wrote it (the server keeps a float64).
        ("big", LogicalType::Decimal, "number"),
        ("yes", LogicalType::Bool, "boolean"),
        ("tags", LogicalType::Json, "array"),
        ("where", LogicalType::Json, "object"),
    ] {
        assert!(
            types.contains(&(name, logical, native)),
            "{name}: {types:?}"
        );
    }
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(text(batch, position(&header, "name"), 0), "ñandú 🐦");
    let n = batch
        .column(position(&header, "n"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    // Above 2^53, exact.
    assert_eq!((n.value(0), n.value(1)), (9007199254740993, -2));
    let f = batch
        .column(position(&header, "f"))
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((f.value(0), f.value(1)), (1.5, 2.0));
    let big = text(batch, position(&header, "big"), 0);
    assert!(big.starts_with("1234567890123456"), "{big}");
    let yes = batch
        .column(position(&header, "yes"))
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(yes.value(0) && !yes.value(1));
    assert_eq!(text(batch, position(&header, "tags"), 0), r#"["a",1]"#);
    assert_eq!(
        text(batch, position(&header, "where"), 0),
        r#"{"lat":1.25}"#
    );
    assert!(batch.column(position(&header, "tags")).is_null(1));
    // `SELECT RAW` gives values, not objects: a `value` column.
    let (header, batches) = result(conn, "SELECT RAW 40 + 2").await;
    assert_eq!(header[0].0, "value");
    let raw = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(raw.value(0), 42);
}

/// What the core checked is what the server runs: no encoding on the way changes a character.
#[tokio::test]
async fn a_statement_reaches_the_server_as_it_was_written() {
    let Some(conn) = connect().await else { return };
    let (header, batches) = result(
        conn.as_ref(),
        "SELECT 'a+b %41 & ñ \\u0041 \\' \"' AS s, \"x\\\"y\" AS t",
    )
    .await;
    assert_eq!(
        text(&batches[0], position(&header, "s"), 0),
        "a+b %41 & ñ A ' \""
    );
    assert_eq!(text(&batches[0], position(&header, "t"), 0), "x\"y");
}

/// The plugin never splits: two statements in one request are the server's to refuse, and it
/// runs neither.
#[tokio::test]
async fn two_statements_in_one_request_are_refused_by_the_server() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let two = collection(conn, "two").await;
    let refused = run(
        conn,
        &format!("INSERT INTO {two} (KEY, VALUE) VALUES ('k', {{}}); SELECT 1"),
    )
    .await
    .expect_err("two statements");
    assert!(
        matches!(&refused, DriverError::Database { code: Some(code), .. } if code == "3000"),
        "{refused:?}"
    );
    // Read through the index (`COUNT(*)` alone would answer from statistics that lag).
    let (_, batches) = result(conn, &format!("SELECT RAW META().id FROM {two}")).await;
    assert!(batches.is_empty(), "nothing of the request ran");
}

#[tokio::test]
async fn errors_are_the_servers_with_their_position_and_the_session_survives() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    match run(conn, "SELECT \"ññññ\" AS a FROM WHERE").await {
        Err(DriverError::Database { code, position, .. }) => {
            assert_eq!(code.as_deref(), Some("3000"));
            // `WHERE`, counted in characters.
            assert_eq!(position, Some(25));
        }
        other => panic!("{other:?}"),
    }
    match run(conn, "SELECT\n  1 1").await {
        Err(DriverError::Database { position, .. }) => assert_eq!(position, Some(12)),
        other => panic!("{other:?}"),
    }
    for (keyspace, expected) in [
        ("spelaion._default.no_such_collection", "12003"),
        ("spelaion.no_such_scope.c", "12021"),
    ] {
        match run(conn, &format!("SELECT * FROM {keyspace}")).await {
            Err(DriverError::Database { code, message, .. }) => {
                assert_eq!(code.as_deref(), Some(expected), "{message}");
            }
            other => panic!("{other:?}"),
        }
    }
    let (_, batches) = result(conn, "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

/// A change says how many documents it changed; a statement that changes none says nothing.
#[tokio::test]
async fn a_change_reports_the_documents_it_changed() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let counts = collection(conn, "counts").await;
    let done = |events: Vec<ExecEvent>| {
        events.into_iter().find_map(|e| match e {
            ExecEvent::Done { rows_affected } => Some(rows_affected),
            _ => None,
        })
    };
    let inserted = run(
        conn,
        &format!("INSERT INTO {counts} (KEY, VALUE) VALUES ('a', {{'n': 1}}), ('b', {{'n': 2}})"),
    )
    .await
    .unwrap();
    assert_eq!(done(inserted), Some(Some(2)));
    let updated = run(conn, &format!("UPDATE {counts} SET n = n + 1 WHERE n > 1"))
        .await
        .unwrap();
    assert_eq!(done(updated), Some(Some(1)));
    let selected = run(conn, &format!("SELECT RAW n FROM {counts} ORDER BY n"))
        .await
        .unwrap();
    assert_eq!(done(selected), Some(None));
}

#[tokio::test]
async fn batches_respect_the_batch_size() {
    let Some(conn) = connect().await else { return };
    let options = ExecOptions {
        batch_size: 3,
        ..ExecOptions::default()
    };
    let events: Vec<ExecEvent> = conn
        .execute("SELECT RAW v FROM ARRAY_RANGE(0, 10) AS v", &options)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let sizes: Vec<usize> = events
        .iter()
        .filter_map(|e| match e {
            ExecEvent::Batch(b) => Some(b.num_rows()),
            _ => None,
        })
        .collect();
    assert_eq!(sizes, [3, 3, 3, 1]);
}

/// A running statement is cancelled by closing its connection: the stream says so, the server
/// records the request as closed by its client, and the session goes on.
#[tokio::test]
async fn a_running_statement_is_cancelled_and_stopped_on_the_server() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let marker = format!("cancel-{}", std::process::id());
    let slow = format!(
        "SELECT COUNT(*) AS n, '{marker}' AS m FROM ARRAY_RANGE(0, 100000) AS a, ARRAY_RANGE(0, 100000) AS b"
    );
    let mut events = conn.execute(&slow, &ExecOptions::default()).await.unwrap();
    // Long enough for the service to log it once it ends (it logs requests past one second).
    tokio::time::sleep(Duration::from_millis(1500)).await;
    conn.cancel_handle().cancel().await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("the stream ends soon after the cancel");
    assert!(
        matches!(ended, Some(Err(DriverError::Cancelled))),
        "{ended:?}"
    );
    // The server stopped it: it is no longer running, and it ended closed by its client.
    let mut state = String::new();
    for _ in 0..20 {
        let (header, batches) = result(
            conn,
            &format!(
                "SELECT RAW state FROM system:completed_requests WHERE statement LIKE '%{marker}%' AND statement NOT LIKE '%completed_requests%'"
            ),
        )
        .await;
        if let Some(batch) = batches.first() {
            state = text(batch, position(&header, "value"), 0);
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(state, "closed");
    let (_, running) = result(
        conn,
        &format!(
            "SELECT RAW 1 FROM system:active_requests WHERE statement LIKE '%{marker}%' AND statement NOT LIKE '%active_requests%'"
        ),
    )
    .await;
    assert!(running.is_empty(), "still running on the server");
    // A cancel with nothing running cancels nothing, and the session goes on.
    conn.cancel_handle().cancel().await.unwrap();
    let (_, batches) = result(conn, "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

#[tokio::test]
async fn the_explorer_lists_buckets_scopes_and_collections() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let orders = collection(conn, "orders").await;
    collection(conn, "empty").await;
    let scope = run_scope();
    let none = format!("{scope}_none");
    setup(
        conn,
        &[
            &format!("CREATE SCOPE IF NOT EXISTS spelaion.{none}"),
            &format!(
                r#"INSERT INTO {orders} (KEY, VALUE) VALUES
                ("o1", {{"n": 1, "who": "Ada", "note": null}}),
                ("o2", {{"n": "two", "who": "Bob", "extra": [1]}})"#
            ),
        ],
    )
    .await;
    assert_eq!(conn.list_databases().await.unwrap(), ["spelaion"]);
    assert_eq!(
        conn.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    let ours = format!("spelaion.{scope}");
    let wanted = [
        "spelaion._default".to_string(),
        ours.clone(),
        format!("spelaion.{none}"),
    ];
    // `system:scopes` lists a new scope a moment after it is created.
    let mut schemas: Vec<String> = Vec::new();
    for _ in 0..120 {
        schemas = conn
            .list_schemas()
            .await
            .unwrap()
            .into_iter()
            .map(|s| s.name)
            .collect();
        if wanted.iter().all(|w| schemas.contains(w)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for listed in &wanted {
        assert!(schemas.contains(listed), "{listed}: {schemas:?}");
    }
    let objects = conn.list_objects(&ours).await.unwrap();
    let names: Vec<(&str, ObjectKind)> =
        objects.iter().map(|o| (o.name.as_str(), o.kind)).collect();
    for listed in ["empty", "orders"] {
        assert!(
            names.contains(&(listed, ObjectKind::Collection)),
            "{listed}: {names:?}"
        );
    }
    assert!(
        conn.list_objects(&format!("spelaion.{none}"))
            .await
            .unwrap()
            .is_empty()
    );
    let defaults: Vec<String> = conn
        .list_objects("spelaion._default")
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.name)
        .collect();
    assert!(defaults.contains(&"_default".to_string()), "{defaults:?}");
    let wanted = [
        ("n", "number | string", false),
        ("who", "string", false),
        ("note", "null", true),
        ("extra", "array", true),
    ];
    // `INFER` samples the documents without the index, so it sees new ones a moment later.
    let mut columns: Vec<(String, String, bool)> = Vec::new();
    for _ in 0..120 {
        columns = conn
            .describe_table(&ours, "orders")
            .await
            .unwrap()
            .columns
            .into_iter()
            .map(|c| (c.name, c.native_type, c.nullable))
            .collect();
        if wanted.len() <= columns.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for (name, native, nullable) in wanted {
        assert!(
            columns.contains(&(name.to_string(), native.to_string(), nullable)),
            "{name}: {columns:?}"
        );
    }
    assert!(conn.describe_table(&ours, "nope").await.is_err());
    // An empty collection has nothing to infer: it is described with no columns.
    let empty = conn.describe_table(&ours, "empty").await.unwrap();
    assert!(empty.columns.is_empty());
    // A connection that names no bucket sees every bucket it may read.
    let (host, port) = addr("SPELAION_TEST_COUCHBASE").unwrap();
    let every = CouchbaseDriver
        .connect(&ConnectParams {
            database: String::new(),
            ..params(host, port)
        })
        .await
        .unwrap();
    assert_eq!(every.current_database().await.unwrap(), None);
    assert!(
        every
            .list_databases()
            .await
            .unwrap()
            .contains(&"spelaion".to_string())
    );
}

#[tokio::test]
async fn a_wrong_password_is_refused_and_never_shown_and_a_missing_role_is_the_statements() {
    let Some((host, port)) = addr("SPELAION_TEST_COUCHBASE") else {
        return;
    };
    let wrong = ConnectParams {
        password: Some(Secret::new("not-the-password-42")),
        ..params(host.clone(), port)
    };
    let Err(refused) = CouchbaseDriver.connect(&wrong).await else {
        panic!("a wrong password was accepted");
    };
    let message = refused.to_string();
    assert!(matches!(refused, DriverError::Connection(_)), "{message}");
    assert!(
        message.contains("refused the user or password"),
        "{message}"
    );
    assert!(!message.contains("not-the-password-42"), "{message}");
    for bucket in ["a b", "a`b", "../x"] {
        let bad = ConnectParams {
            database: bucket.into(),
            ..params(host.clone(), port)
        };
        assert!(CouchbaseDriver.connect(&bad).await.is_err(), "{bucket:?}");
    }
    // A user without a role on the bucket logs in; the statement it may not run is refused as
    // the statement's, not as a refused login (the service answers both with 401).
    let admin = CouchbaseDriver
        .connect(&params(host.clone(), port))
        .await
        .unwrap();
    let user = format!("norole{}", std::process::id());
    setup(
        admin.as_ref(),
        &[&format!("CREATE USER {user} PASSWORD 'norole-pw-1'")],
    )
    .await;
    let limited = CouchbaseDriver
        .connect(&ConnectParams {
            user: user.clone(),
            password: Some(Secret::new("norole-pw-1")),
            ..params(host, port)
        })
        .await
        .expect("a user without roles logs in");
    let denied = run(
        limited.as_ref(),
        "SELECT * FROM spelaion._default._default LIMIT 1",
    )
    .await;
    setup(admin.as_ref(), &[&format!("DROP USER {user}")]).await;
    match denied {
        Err(DriverError::Database { code, .. }) => assert_eq!(code.as_deref(), Some("13014")),
        other => panic!("{other:?}"),
    }
}

/// `prefer`, the connection form's default: TLS against an HTTPS port, plain HTTP against the
/// Query Service's plain one, soon.
#[tokio::test]
async fn prefer_speaks_plain_http_to_a_plain_port_and_tls_to_a_tls_one() {
    let Some((host, port)) = addr("SPELAION_TEST_COUCHBASE") else {
        return;
    };
    let prefer = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(host, port)
    };
    let started = std::time::Instant::now();
    let conn = CouchbaseDriver.connect(&prefer).await.expect("connects");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);

    let Some((tls_host, tls_port)) = addr("SPELAION_TEST_COUCHBASE_TLS") else {
        return;
    };
    let over_tls = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(tls_host, tls_port)
    };
    let conn = CouchbaseDriver.connect(&over_tls).await.expect("connects");
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

fn keys() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys")
}

/// TLS to 127.0.0.1, the address a tunnel gives, with the certificate checked against the
/// connection's host name.
#[tokio::test]
async fn tls_is_verified_against_the_host_name_not_the_address() {
    let Some((host, port)) = addr("SPELAION_TEST_COUCHBASE_TLS") else {
        return;
    };
    let address = format!("{host}:{port}")
        .parse::<std::net::SocketAddr>()
        .expect("an address");
    let tls = |name: &str| ConnectParams {
        host: name.into(),
        port,
        connect_addr: Some(address),
        tls: TlsMode::VerifyFull,
        ca_certificate: Some(keys().join("ca.crt")),
        ..params(name.into(), port)
    };
    let conn = CouchbaseDriver
        .connect(&tls("couchbase.spelaion.test"))
        .await
        .expect("connects over TLS");
    let (header, batches) = result(conn.as_ref(), "SELECT 'over tls' AS s").await;
    assert_eq!(text(&batches[0], position(&header, "s"), 0), "over tls");
    let Err(refused) = CouchbaseDriver.connect(&tls("another.spelaion.test")).await else {
        panic!("a certificate for another name was accepted");
    };
    assert!(refused.to_string().contains("TLS"), "{refused}");
}
