# spelaiondb-plugin-couchbase

Couchbase for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop database
client: the engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for Couchbase. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042): you do not install
this by hand, it comes with SpelaionDB.

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.5. Experimental until SpelaionDB 1.0.
- **Engine:** `couchbase`, Couchbase Server 7.6 and later (tested on Community Edition 8.0),
  through the cluster's Query Service (port 8093, 18093 with TLS). SQL++ (N1QL) is read, split
  and guarded by SpelaionDB's core; this plugin runs each statement as it is given, one per
  request, and cancels a running one. The explorer lists each bucket's scopes and their
  collections, and describes a collection from a sample of its documents (`INFER`).
- **Not here:** transactions (the Query Service ties them to a `txid` each request must carry;
  SpelaionDB refuses `BEGIN WORK` and the rest), the key-value API, Search, Analytics and
  Eventing, client certificates.
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (Couchbase Server Community Edition 8.0.2 in Docker, set up by its
health check, and the same behind a TLS proxy), and

```bash
SPELAION_TEST_COUCHBASE=127.0.0.1:18093 SPELAION_TEST_COUCHBASE_TLS=127.0.0.1:18443 cargo test
```

runs the type zoo, the explorer, cancelling, TLS and the protocol's conformance set against
this plugin's own program. Without the variables the tests that need the server are skipped,
which does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_COUCHBASE=/path/to/target/debug/spelaiondb-plugin-couchbase`, in
SpelaionDB's repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
