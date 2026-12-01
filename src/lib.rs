//! Couchbase for SpelaionDB (ADR-056 there): SQL++, read by SpelaionDB's core (its `couchbase`
//! dialect splits, quotes and guards it) and sent here one statement at a time, each run as it
//! is written through the cluster's Query Service (`POST /query/service`, port 8093, 18093 with
//! TLS).
//!
//! - `http.rs` opens the plugin's own connections to `connect_addr` when it is given (the local
//!   end of SpelaionDB's tunnel or proxy), never through a system proxy, with TLS verified
//!   against `host` (`tls.rs`, libpq's modes). The user and password travel in HTTP Basic on
//!   every request; the service keeps no session.
//! - `result.rs` turns the service's JSON results into rows.
//! - The explorer: a connection sees every bucket its user may read, or only the one its
//!   `database` names. Each bucket's scopes are the schemas, named `bucket.scope` (a scope's name
//!   never holds a `.`, a bucket's may, so the last `.` divides them), and their collections are
//!   the objects, read from `system:keyspaces` and `system:scopes`. A collection is described by
//!   `INFER` over a sample of its documents, asking for no sample values.
//!
//! Each statement is a request of its own, read with `request_plus` consistency (a statement
//! sees what the ones before it wrote). A running statement is cancelled by closing its
//! connection, which the service answers by stopping it. Transactions are not offered: the
//! service ties the statements of one to a `txid` each request must carry, and the core refuses
//! `BEGIN WORK` and the rest before they are sent. Requests of a session go one at a time
//! through an actor (a tokio task).

mod http;
mod result;
mod tls;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ColumnInfo, ConnectParams, Connection, Driver, DriverError,
    EventStream, ExecEvent, ExecOptions, Notice, ObjectInfo, ObjectKind, Result, SchemaInfo,
    TableInfo,
};
use tokio::sync::{Notify, mpsc, oneshot};

/// The Query Service's endpoint.
const QUERY: &str = "/query/service";

/// The server's version: also the first request, which checks the server, the TLS and the
/// login without reading any bucket.
const VERSION: &str = "SELECT RAW ds_version()";

/// The Couchbase driver. `user` and `password` log in to the cluster; `database`, when set, is
/// the one bucket the explorer shows.
#[derive(Debug, Default, Clone)]
pub struct CouchbaseDriver;

#[async_trait]
impl Driver for CouchbaseDriver {
    fn engine(&self) -> &str {
        "couchbase"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if let Some(key) = params.options.keys().next() {
            return Err(DriverError::Connection(format!(
                "{key} is not a setting of a Couchbase connection"
            )));
        }
        if params.client_certificate.is_some() || params.client_key.is_some() {
            return Err(DriverError::Connection(
                "this plugin logs in to Couchbase with a user and a password: client certificates are not supported".into(),
            ));
        }
        let bucket = params.database.trim();
        let bucket = if bucket.is_empty() {
            None
        } else {
            Some(bucket_name(bucket)?)
        };
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref())?;
        let endpoint = Arc::new(http::Endpoint::new(
            params.host.clone(),
            params.port,
            params.connect_addr,
            tls,
            params.connect_timeout(),
            params.user.clone(),
            params.password.clone(),
        ));
        let mut client = http::Client::new(endpoint.clone());
        match tokio::time::timeout(
            params.connect_timeout(),
            query(&mut client, &endpoint, VERSION, Map::new()),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(DriverError::Connection(format!(
                    "the server did not answer within {} s",
                    params.connect_timeout().as_secs()
                )));
            }
        }
        let running = Arc::new(Running::default());
        let (commands, inbox) = mpsc::unbounded_channel();
        tokio::spawn(actor(
            client,
            endpoint,
            bucket.clone(),
            running.clone(),
            inbox,
        ));
        Ok(Box::new(CouchbaseConnection {
            commands,
            bucket,
            cancel: Arc::new(Canceller(running)),
            capabilities: Capabilities {
                schemas: true,
                cancel: true,
                ..Capabilities::default()
            },
        }))
    }
}

/// A bucket's name as Couchbase allows it: letters, digits, `.`, `-`, `_` and `%`, at most 100.
/// Anything else is refused rather than quoted, so a name read from a file is plainly one.
fn bucket_name(name: &str) -> Result<String> {
    if name.len() > 100
        || name.starts_with('.')
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '%'))
    {
        return Err(DriverError::Connection(format!(
            "{name:?} is not a Couchbase bucket name: letters, digits, `.`, `-`, `_` and `%`"
        )));
    }
    Ok(name.to_string())
}

/// A name in backticks, as SpelaionDB's `couchbase` dialect quotes it: a backtick doubled, a
/// backslash escaped.
fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "``"))
}

// ------------------------------------------------------------------------------ requests

/// What a statement gave back.
struct Outcome {
    results: Vec<Value>,
    /// `metrics.mutationCount`, for a statement that changed documents.
    mutations: Option<u64>,
    warnings: Vec<String>,
}

/// One statement, sent as it was given, with `extra` fields beside it in the request (named
/// arguments `$name`, a `client_context_id`). Every statement reads with `request_plus`
/// consistency, so it sees what the session's earlier statements wrote.
async fn query(
    client: &mut http::Client,
    endpoint: &http::Endpoint,
    statement: &str,
    extra: Map<String, Value>,
) -> Result<Outcome> {
    let mut body = Map::new();
    body.insert("statement".into(), Value::from(statement));
    body.insert("scan_consistency".into(), Value::from("request_plus"));
    body.extend(extra);
    let answer = client
        .post(QUERY, Value::Object(body).to_string())
        .await
        .map_err(|e| scrubbed(e, endpoint))?;
    read(answer, statement, endpoint)
}

/// What the service's answer says: its results, or its first error.
fn read(answer: http::Answer, statement: &str, endpoint: &http::Endpoint) -> Result<Outcome> {
    let status = answer.status;
    let Ok(Value::Object(mut map)) = serde_json::from_slice::<Value>(&answer.body) else {
        let text = endpoint.scrub(String::from_utf8_lossy(&answer.body).trim());
        if status == hyper::StatusCode::UNAUTHORIZED {
            return Err(refused_login(&text));
        }
        return Err(DriverError::Connection(if text.is_empty() {
            format!("the server answered {status}")
        } else {
            format!("the server answered {status}: {text}")
        }));
    };
    if let Some(first) = map
        .get("errors")
        .and_then(Value::as_array)
        .and_then(|errors| errors.first())
    {
        return Err(error(status, first, statement, endpoint));
    }
    if !status.is_success() {
        return Err(DriverError::Connection(format!(
            "the server answered {status}"
        )));
    }
    match map.get("status").and_then(Value::as_str) {
        Some("success") | None => {}
        Some(other) => {
            return Err(DriverError::Other(format!(
                "the statement ended as {other}"
            )));
        }
    }
    let results = match map.remove("results") {
        Some(Value::Array(results)) => results,
        _ => Vec::new(),
    };
    let mutations = map
        .get("metrics")
        .and_then(|m| m.get("mutationCount"))
        .and_then(Value::as_u64);
    let warnings = map
        .get("warnings")
        .and_then(Value::as_array)
        .map(|w| {
            w.iter()
                .filter_map(|w| w.get("msg").and_then(Value::as_str))
                .map(|m| endpoint.scrub(m))
                .collect()
        })
        .unwrap_or_default();
    Ok(Outcome {
        results,
        mutations,
        warnings,
    })
}

/// The codes of a refused login (`Error authorizing against cluster cause: Failure to
/// authenticate user`): every other error the service sends with 401 is a statement the user
/// may not run, answered as the statement's.
const LOGIN_REFUSED: &[i64] = &[2120, 10000];

fn refused_login(detail: &str) -> DriverError {
    if detail.is_empty() {
        DriverError::Connection("the server refused the user or password".into())
    } else {
        DriverError::Connection(format!("the server refused the user or password: {detail}"))
    }
}

/// The service's error `{"code", "msg", "line", "column", "reason"}` as the statement's, with
/// its position in characters when the service gives one.
fn error(
    status: hyper::StatusCode,
    e: &Value,
    statement: &str,
    endpoint: &http::Endpoint,
) -> DriverError {
    let code = e.get("code").and_then(Value::as_i64);
    let message = endpoint.scrub(
        e.get("msg")
            .and_then(Value::as_str)
            .unwrap_or("the statement failed"),
    );
    if status == hyper::StatusCode::UNAUTHORIZED && code.is_some_and(|c| LOGIN_REFUSED.contains(&c))
    {
        return refused_login(&message);
    }
    let at = |key: &str| e.get(key).and_then(Value::as_u64);
    DriverError::Database {
        code: code.map(|c| c.to_string()),
        message,
        detail: e
            .get("reason")
            .filter(|r| !r.is_null())
            .map(|r| endpoint.scrub(&r.to_string())),
        hint: None,
        position: match (at("line"), at("column")) {
            (Some(line), Some(column)) => position(statement, line, column),
            _ => None,
        },
    }
}

/// The 1-based character position of `line` and `column` (both 1-based, a column counted in
/// characters) in `statement`.
fn position(statement: &str, line: u64, column: u64) -> Option<u32> {
    if line == 0 || column == 0 {
        return None;
    }
    let mut before = 0u64;
    let mut lines = statement.split('\n');
    for _ in 1..line {
        before += lines.next()?.chars().count() as u64 + 1;
    }
    u32::try_from(before + column).ok()
}

fn scrubbed(e: DriverError, endpoint: &http::Endpoint) -> DriverError {
    match e {
        DriverError::Connection(m) => DriverError::Connection(endpoint.scrub(&m)),
        DriverError::Other(m) => DriverError::Other(endpoint.scrub(&m)),
        other => other,
    }
}

// ------------------------------------------------------------------------------ the catalog

/// Every collection of the keyspaces the user may read: `system:keyspaces` names a bucket's
/// default collection by the bucket alone, every other with its bucket and scope.
const KEYSPACES: &str = "SELECT k.`bucket`, k.`scope`, k.name FROM system:keyspaces AS k";

/// Every scope but `_default` (which `system:scopes` leaves out), so a scope with no collection
/// is listed too.
const SCOPES: &str = "SELECT s.`bucket`, s.name FROM system:scopes AS s";

/// The scope a bucket's default collection is in, and its name.
const DEFAULT: &str = "_default";

/// Each bucket's scopes, each with its collections, sorted.
type Catalog = BTreeMap<(String, String), BTreeSet<String>>;

fn text(row: &Value, key: &str) -> Option<String> {
    row.get(key).and_then(Value::as_str).map(str::to_string)
}

/// The catalog from what `KEYSPACES` and `SCOPES` gave, of `bucket` alone when it is given.
fn catalog(keyspaces: &[Value], scopes: &[Value], bucket: Option<&str>) -> Catalog {
    let mut out = Catalog::new();
    for row in keyspaces {
        let Some(name) = text(row, "name") else {
            continue;
        };
        let (b, s, c) = match (text(row, "bucket"), text(row, "scope")) {
            (Some(b), Some(s)) => (b, s, name),
            // A bucket's own keyspace: its default collection.
            _ => (name, DEFAULT.to_string(), DEFAULT.to_string()),
        };
        out.entry((b, s)).or_default().insert(c);
    }
    for row in scopes {
        if let (Some(b), Some(s)) = (text(row, "bucket"), text(row, "name")) {
            out.entry((b, s)).or_default();
        }
    }
    if let Some(bucket) = bucket {
        out.retain(|(b, _), _| b == bucket);
    }
    out
}

/// A schema's name: `bucket.scope`.
fn schema_name(bucket: &str, scope: &str) -> String {
    format!("{bucket}.{scope}")
}

/// The bucket and scope of a schema's name: a scope's name never holds a `.`, a bucket's may.
fn split_schema(schema: &str) -> Result<(&str, &str)> {
    schema
        .rsplit_once('.')
        .filter(|(b, s)| !b.is_empty() && !s.is_empty())
        .ok_or_else(|| {
            DriverError::Other(format!(
                "{schema:?} is not a Couchbase scope: its name is bucket.scope"
            ))
        })
}

/// The scopes as schemas. `_system`, which holds Couchbase's own collections, is a system one.
fn schemas(catalog: &Catalog) -> Vec<SchemaInfo> {
    catalog
        .keys()
        .map(|(b, s)| SchemaInfo {
            name: schema_name(b, s),
            system: s == "_system",
        })
        .collect()
}

fn objects(catalog: &Catalog, schema: &str) -> Result<Vec<ObjectInfo>> {
    let (bucket, scope) = split_schema(schema)?;
    let Some(collections) = catalog.get(&(bucket.to_string(), scope.to_string())) else {
        return Err(DriverError::Other(format!(
            "there is no scope {scope} in a bucket {bucket} this connection sees"
        )));
    };
    Ok(collections
        .iter()
        .map(|c| ObjectInfo {
            schema: schema.to_string(),
            name: c.clone(),
            kind: ObjectKind::Collection,
            estimated_rows: None,
            comment: None,
        })
        .collect())
}

/// How many documents `INFER` reads to describe a collection: a sample, never all of them.
const INFER_SAMPLE: u32 = 1000;

/// `INFER`'s error for a collection it found no document in (`No documents found, unable to
/// infer schema.`): an empty collection, described with no columns.
const INFER_FOUND_NOTHING: &str = "7014";

/// The statement that describes a collection's documents, with no sample values.
fn infer_statement(bucket: &str, scope: &str, collection: &str) -> String {
    format!(
        "INFER {}.{}.{} WITH {{\"sample_size\": {INFER_SAMPLE}, \"num_sample_values\": 0}}",
        quoted(bucket),
        quoted(scope),
        quoted(collection)
    )
}

/// A collection's columns from what `INFER` found: each top-level field of every flavour of
/// document, in the order first seen, with the types it had (`number | string`). A field is
/// nullable unless every document of a flavour that has it has it, and never as null.
fn described(object: ObjectInfo, inferred: &[Value]) -> TableInfo {
    let flavours: Vec<&Value> = inferred
        .iter()
        .flat_map(|v| match v {
            Value::Array(items) => items.iter().collect::<Vec<_>>(),
            other => vec![other],
        })
        .collect();
    let mut order: Vec<String> = Vec::new();
    let mut types: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut always: BTreeMap<String, bool> = BTreeMap::new();
    for flavour in &flavours {
        let Some(properties) = flavour.get("properties").and_then(Value::as_object) else {
            continue;
        };
        for (name, property) in properties {
            // `INFER`'s own: the documents' keys, which are not a field of theirs.
            if name == "~meta" {
                continue;
            }
            if !types.contains_key(name) {
                order.push(name.clone());
            }
            let set = types.entry(name.clone()).or_default();
            match property.get("type") {
                Some(Value::String(t)) => {
                    set.insert(t.clone());
                }
                Some(Value::Array(ts)) => {
                    set.extend(ts.iter().filter_map(Value::as_str).map(str::to_string));
                }
                _ => {}
            }
            // The share of the flavour's documents that have it: one number, or one per type
            // when it has several.
            let share: f64 = match property.get("%docs") {
                Some(Value::Array(shares)) => shares.iter().filter_map(Value::as_f64).sum(),
                Some(share) => share.as_f64().unwrap_or(0.0),
                None => 0.0,
            };
            let present = share >= 100.0 - 1e-9;
            let entry = always.entry(name.clone()).or_insert(true);
            *entry &= present;
        }
    }
    // A flavour without the field leaves it missing in some documents.
    for name in &order {
        let in_every = flavours.iter().all(|f| {
            f.get("properties")
                .and_then(Value::as_object)
                .is_some_and(|p| p.contains_key(name))
        });
        if !in_every {
            always.insert(name.clone(), false);
        }
    }
    let columns = order
        .into_iter()
        .map(|name| {
            let set = &types[&name];
            let nullable = !always[&name] || set.contains("null");
            let shown: Vec<&str> = set
                .iter()
                .map(String::as_str)
                .filter(|t| *t != "null" || set.len() == 1)
                .collect();
            ColumnInfo {
                native_type: if shown.is_empty() {
                    "any".to_string()
                } else {
                    shown.join(" | ")
                },
                nullable,
                default: None,
                comment: None,
                name,
            }
        })
        .collect();
    TableInfo {
        object,
        columns,
        primary_key: Vec::new(),
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        constraints: Vec::new(),
    }
}

// ------------------------------------------------------------------------------ the session

type Reply<T> = oneshot::Sender<Result<T>>;

enum Command {
    Execute {
        statement: String,
        batch_size: usize,
        events: mpsc::Sender<Result<ExecEvent>>,
    },
    Version(Reply<String>),
    Catalog(Reply<Catalog>),
    Describe(String, String, Reply<TableInfo>),
}

/// Whether a statement is running, and the bell that cancels it.
#[derive(Default)]
struct Running {
    now: Mutex<bool>,
    cancel: Notify,
}

/// Each statement's `client_context_id`, unique in this process: it names the statement in the
/// service's `system:active_requests` and `system:completed_requests`.
fn context_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    format!(
        "spelaiondb-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

async fn actor(
    mut client: http::Client,
    endpoint: Arc<http::Endpoint>,
    bucket: Option<String>,
    running: Arc<Running>,
    mut inbox: mpsc::UnboundedReceiver<Command>,
) {
    while let Some(command) = inbox.recv().await {
        match command {
            Command::Execute {
                statement,
                batch_size,
                events,
            } => {
                let cancelled = running.cancel.notified();
                tokio::pin!(cancelled);
                // Listening before the statement counts as running, so no cancel is missed.
                cancelled.as_mut().enable();
                *running.now.lock().expect("lock poisoned") = true;
                let extra = Map::from_iter([("client_context_id".into(), json!(context_id()))]);
                let outcome = tokio::select! {
                    _ = &mut cancelled => None,
                    outcome = query(&mut client, &endpoint, &statement, extra) => Some(outcome),
                };
                *running.now.lock().expect("lock poisoned") = false;
                let outcome = match outcome {
                    Some(outcome) => outcome,
                    None => {
                        // Closing the connection stops the statement on the server.
                        client.abort();
                        Err(DriverError::Cancelled)
                    }
                };
                let result = outcome.and_then(|o| {
                    let rows = result::rows(o.results);
                    Ok((result::batches(&rows, batch_size)?, o.mutations, o.warnings))
                });
                match result {
                    Ok((batches, mutations, warnings)) => {
                        for warning in warnings {
                            let notice = Notice {
                                severity: "WARNING".into(),
                                message: warning,
                            };
                            if events.send(Ok(ExecEvent::Notice(notice))).await.is_err() {
                                break;
                            }
                        }
                        if let Some((schema, batches)) = batches {
                            if events.send(Ok(ExecEvent::Columns(schema))).await.is_err() {
                                continue;
                            }
                            for batch in batches {
                                if events.send(Ok(ExecEvent::Batch(batch))).await.is_err() {
                                    break;
                                }
                            }
                        }
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: mutations,
                            }))
                            .await;
                    }
                    Err(e) => {
                        let _ = events.send(Err(e)).await;
                    }
                }
            }
            Command::Version(reply) => {
                let result = query(&mut client, &endpoint, VERSION, Map::new())
                    .await
                    .map(|o| match o.results.first().and_then(Value::as_str) {
                        Some(version) => format!("Couchbase Server {version}"),
                        None => "Couchbase Server".to_string(),
                    });
                let _ = reply.send(result);
            }
            Command::Catalog(reply) => {
                let result = async {
                    let keyspaces = query(&mut client, &endpoint, KEYSPACES, Map::new()).await?;
                    let scopes = query(&mut client, &endpoint, SCOPES, Map::new()).await?;
                    Ok(catalog(
                        &keyspaces.results,
                        &scopes.results,
                        bucket.as_deref(),
                    ))
                }
                .await;
                let _ = reply.send(result);
            }
            Command::Describe(schema, name, reply) => {
                let result = async {
                    let keyspaces = query(&mut client, &endpoint, KEYSPACES, Map::new()).await?;
                    let scopes = query(&mut client, &endpoint, SCOPES, Map::new()).await?;
                    let all = catalog(&keyspaces.results, &scopes.results, bucket.as_deref());
                    let Some(object) = objects(&all, &schema)?.into_iter().find(|o| o.name == name)
                    else {
                        return Err(DriverError::Other(format!(
                            "{schema} has no collection {name} to describe"
                        )));
                    };
                    let (b, s) = split_schema(&schema)?;
                    let inferred = match query(
                        &mut client,
                        &endpoint,
                        &infer_statement(b, s, &name),
                        Map::new(),
                    )
                    .await
                    {
                        Ok(inferred) => inferred.results,
                        // An empty collection: nothing to infer, so no columns.
                        Err(DriverError::Database { code, .. })
                            if code.as_deref() == Some(INFER_FOUND_NOTHING) =>
                        {
                            Vec::new()
                        }
                        Err(e) => return Err(e),
                    };
                    Ok(described(object, &inferred))
                }
                .await;
                let _ = reply.send(result);
            }
        }
    }
}

struct CouchbaseConnection {
    commands: mpsc::UnboundedSender<Command>,
    /// The one bucket the explorer shows, when the connection names one.
    bucket: Option<String>,
    cancel: Arc<Canceller>,
    capabilities: Capabilities,
}

fn gone() -> DriverError {
    DriverError::Connection("the Couchbase connection is closed".into())
}

impl CouchbaseConnection {
    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(make(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())?
    }
}

#[async_trait]
impl Connection for CouchbaseConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    /// One statement, sent exactly as SpelaionDB's core gives it: the plugin never reads it.
    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        let (events, rx) = mpsc::channel(4);
        self.commands
            .send(Command::Execute {
                statement: sql.to_string(),
                batch_size: opts.batch_size.max(1),
                events,
            })
            .map_err(|_| gone())?;
        Ok(Box::pin(futures_util::stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|event| (event, rx)) },
        )))
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn server_version(&self) -> Result<String> {
        self.ask(Command::Version).await
    }

    async fn current_database(&self) -> Result<Option<String>> {
        Ok(self.bucket.clone())
    }

    async fn database_context(&self) -> Result<Option<String>> {
        self.current_database().await
    }

    /// A statement names its keyspace as `bucket.scope.collection`: there is no database to
    /// move to, only the bucket the connection names.
    async fn select_database(&self, database: &str) -> Result<()> {
        if self.bucket.as_deref() == Some(database) {
            return Ok(());
        }
        Err(DriverError::Other(
            "a Couchbase statement names its bucket in each keyspace (bucket.scope.collection): there is no database to change to".into(),
        ))
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        let catalog = self.ask(Command::Catalog).await?;
        let buckets: BTreeSet<String> = catalog.keys().map(|(b, _)| b.clone()).collect();
        Ok(buckets.into_iter().collect())
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(schemas(&self.ask(Command::Catalog).await?))
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        objects(&self.ask(Command::Catalog).await?, schema)
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        let (schema, name) = (schema.to_string(), name.to_string());
        self.ask(|reply| Command::Describe(schema, name, reply))
            .await
    }
}

/// Cancels the session's running statement, if one is running: the actor closes its connection,
/// and the service stops a statement whose client has gone.
struct Canceller(Arc<Running>);

#[async_trait]
impl CancelHandle for Canceller {
    async fn cancel(&self) -> Result<()> {
        if *self.0.now.lock().expect("lock poisoned") {
            self.0.cancel.notify_waiters();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(json: &str) -> Vec<Value> {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn bucket_names_are_checked_not_quoted() {
        assert_eq!(bucket_name("travel-sample").unwrap(), "travel-sample");
        assert_eq!(bucket_name("a.b_c%d").unwrap(), "a.b_c%d");
        for bad in ["a b", "a`b", ".hidden", "a/b", "é", &"x".repeat(101)] {
            assert!(bucket_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn names_are_quoted_as_the_dialect_quotes_them() {
        assert_eq!(quoted("orders"), "`orders`");
        assert_eq!(quoted("we`ird\\"), "`we``ird\\\\`");
        assert_eq!(
            infer_statement("b.x", "s", "c"),
            "INFER `b.x`.`s`.`c` WITH {\"sample_size\": 1000, \"num_sample_values\": 0}"
        );
    }

    #[test]
    fn the_catalog_has_each_buckets_scopes_and_collections() {
        let keyspaces = rows(
            r#"[{"name":"travel"},
                {"bucket":"travel","scope":"inventory","name":"hotel"},
                {"bucket":"travel","scope":"inventory","name":"airline"},
                {"bucket":"travel","scope":"_default","name":"extra"},
                {"bucket":"b.x","scope":"s","name":"c"}]"#,
        );
        let scopes = rows(
            r#"[{"bucket":"travel","name":"inventory"},{"bucket":"travel","name":"empty"},
                {"bucket":"travel","name":"_system"}]"#,
        );
        let all = catalog(&keyspaces, &scopes, None);
        let listed: Vec<(String, bool)> = schemas(&all)
            .into_iter()
            .map(|s| (s.name, s.system))
            .collect();
        assert_eq!(
            listed,
            [
                ("b.x.s".to_string(), false),
                ("travel._default".into(), false),
                ("travel._system".into(), true),
                ("travel.empty".into(), false),
                ("travel.inventory".into(), false),
            ]
        );
        let names = |schema: &str| -> Vec<String> {
            objects(&all, schema)
                .unwrap()
                .into_iter()
                .map(|o| o.name)
                .collect()
        };
        assert_eq!(names("travel._default"), ["_default", "extra"]);
        assert_eq!(names("travel.inventory"), ["airline", "hotel"]);
        assert_eq!(names("b.x.s"), ["c"]);
        assert!(names("travel.empty").is_empty());
        assert!(objects(&all, "travel.nope").is_err());
        assert!(objects(&all, "nodot").is_err());
        // A connection that names a bucket sees that bucket alone.
        let one = catalog(&keyspaces, &scopes, Some("b.x"));
        assert_eq!(schemas(&one).len(), 1);
    }

    #[test]
    fn a_collection_is_described_from_what_infer_found() {
        let inferred = rows(
            r##"[[{"#docs":2,"properties":{"name":{"type":"string","%docs":100},"n":{"type":["number","string"],"%docs":[50,50]},"note":{"type":["null","string"],"%docs":[50,50]},"opt":{"type":"boolean","%docs":50},"~meta":{"type":"object","%docs":100}}},
                 {"#docs":1,"properties":{"name":{"type":"string","%docs":100},"tags":{"type":"array","%docs":100}}}]]"##,
        );
        let object = ObjectInfo {
            schema: "b.s".into(),
            name: "c".into(),
            kind: ObjectKind::Collection,
            estimated_rows: None,
            comment: None,
        };
        let table = described(object, &inferred);
        let columns: Vec<(&str, &str, bool)> = table
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.native_type.as_str(), c.nullable))
            .collect();
        assert_eq!(
            columns,
            [
                ("name", "string", false),
                ("n", "number | string", true),
                ("note", "string", true),
                ("opt", "boolean", true),
                ("tags", "array", true),
            ]
        );
    }

    #[test]
    fn an_error_position_is_counted_in_characters_over_lines() {
        assert_eq!(position("SELECT 1 1", 1, 10), Some(10));
        assert_eq!(position("SELECT\n'ñ' x", 2, 5), Some(12));
        assert_eq!(position("SELECT 1", 3, 1), None);
        assert_eq!(position("SELECT 1", 0, 1), None);
    }
}
