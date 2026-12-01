# SpelaionDB's Couchbase plugin — rules for agents

Couchbase for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver,
and a small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**All the code is written by an agent and nobody reviews it line by line**: the compiler, the
tests and CI are the only reviewer. Write accordingly. SpelaionDB's own `AGENTS.md` and its
ADRs rule here too (above all ADR-041, ADR-042 and ADR-056, and `docs/plugin-protocol.md`); this
file says only what is different in this repository.

## Map
- `src/lib.rs`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). Each session is an actor (a tokio task) its requests go through, one
  at a time. The explorer: each bucket's scopes are the schemas, named `bucket.scope` (a scope's
  name never holds a `.`, a bucket's may: the last `.` divides them), their collections the
  objects, read from `system:keyspaces` and `system:scopes`; a collection is described by
  `INFER` over a sample, with no sample values. A connection's `database`, when set, is the one
  bucket shown.
- `src/http.rs`: the HTTP/1.1 connection to the Query Service, opened by the plugin itself to
  `connect_addr` when it is given (the local end of SpelaionDB's tunnel or proxy), never through
  a system proxy. HTTP Basic on every request. `Client::abort` closes the connection, which is
  how a running statement is cancelled.
- `src/tls.rs`: libpq's TLS modes over rustls (ring). No client certificate.
- `src/result.rs`: the service's JSON results as Arrow columns. **Nothing is rounded**: numbers
  keep the server's text (`serde_json`'s `arbitrary_precision`), an integer past 64 bits is
  exact text, and a column whose values mix types is JSON, never a column that changes type.
- `src/bin/spelaiondb-plugin-couchbase.rs`: the program.
- `tests/couchbase.rs`: the type zoo, statements as written, errors and their positions,
  mutation counts, batches, cancelling, the explorer, logins and roles, `prefer` and TLS
  against a real server. **A new type is added there first.** `tests/conformance.rs`:
  SpelaionDB's conformance set (its cancel check included), and `plugin.toml` checked against
  the program.
- `testing/compose.yaml` and `ci/services.sh`: Couchbase Server Community Edition 8.0.2 (by
  digest) in 1 GB, set up by its health check (`testing/couchbase-init.sh`: the cluster, then the
  bucket `spelaion`), and an HTTPS proxy in front of its Query Service (`testing/gen-keys.sh`
  makes its test keys).

## What the Query Service does, and what this plugin does about it
Each was found against the server; `tests/couchbase.rs` checks the ones a change could break.
- **One statement per request**: a second one is a syntax error (code 3000) and nothing of the
  request runs. The plugin never splits: SpelaionDB's core does.
- **Every body is JSON** (`application/json`): the statement reaches the server as the core
  checked it, with no form encoding on the way
  (`a_statement_reaches_the_server_as_it_was_written`). Never change the content type.
- **A refused login and a missing role both come with HTTP 401.** A refused login has code 2120
  (or 10000) and is a connection error; any other code (13014, a role the user lacks) is the
  statement's error. Never read 401 alone as a wrong password.
- **Every statement reads with `request_plus`**, so it sees what the session wrote before it,
  **but only through an index**: a collection without one is read by a sequential scan, which
  sees a write a moment later whatever the consistency, and `COUNT(*)` alone answers from
  statistics that lag. That is the server's; the tests create a primary index on their
  collections.
- **`INFER` samples documents without the index**: it sees a new document a moment after it is
  written, and answers code 7014 for a collection it finds nothing in (described here with no
  columns).
- **A new scope or collection is seen a moment after it is created**, and **a collection dropped
  and created again under the same name is read as the old one for a while**. The tests create
  new names in a scope of their own per run, wait until the service sees them, and drop the
  scopes earlier runs left.
- **Cancelling closes the connection**: the service stops a request whose client has gone (it
  ends as `closed` in `system:completed_requests`), which needs no role, unlike deleting it from
  `system:active_requests`. Each statement carries a `client_context_id` that names it there.
- **Transactions are not offered**: `BEGIN WORK` returns a `txid` every later statement of the
  transaction must carry. The core refuses `BEGIN`, `START`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`
  and `SET TRANSACTION` before they are sent.
- **A whole result comes in one answer** (bounded by `MAX_BODY`), with no cursor.
- **Error positions** are a line and a column counted in characters, 1-based; the message
  itself may show a multi-byte character as `�` (the server writes bytes there).
- **The Community Edition has no JavaScript functions, `ADVISE` or `UPDATE STATISTICS`**, and
  creates buckets in Couchstore only (8.0 defaults to Magma, an Enterprise feature):
  `testing/couchbase-init.sh` says so to `bucket-create`.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent and introspects.
So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's repository, "What a
plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment. Every error has it, and the header it travels in, taken out.
- **It runs what it is sent.** It never decides whether a statement is a read, and never changes
  one, not even its encoding.
- **Nothing is run again** after a connection is lost: a request lost on the way is an error.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one.
- **What it runs on its own reads the catalog**, and to describe one collection a sample of its
  documents through `INFER`, which returns their shape and no values (`num_sample_values: 0`).

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-plugin-sdk` and, for the tests, `spelaion-plugin-host` are git
dependencies on a tag of SpelaionDB's repository (`plugin-sdk-vX.Y.Z`), all on the same tag.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares (the
template's repository, called by commit): the four platforms, each archive with its SHA-256,
and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing is signed
and no secret lives here**: a release reaches users only when SpelaionDB's repository pins its
hashes in a pull request of its own, whose CI runs SpelaionDB's tests through that exact build
(ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for an
owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variables they are skipped, and that does
  **not** count as tested): `ci/services.sh`, then
  `SPELAION_TEST_COUCHBASE=127.0.0.1:18093 SPELAION_TEST_COUCHBASE_TLS=127.0.0.1:18443 cargo test`.
- `cargo deny check` if dependencies change.
- A change to how values are laid out is checked against SpelaionDB too: build this program
  and run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_COUCHBASE=<this program>` with a
  development build there).
