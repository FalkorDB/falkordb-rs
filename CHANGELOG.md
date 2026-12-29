# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.12.3](https://github.com/FalkorDB/falkordb-rs/compare/v0.12.2...v0.12.3) - 2026-12-29

### Other

- Group Dependabot updates: one pull request a week for the GitHub Actions and one for the cargo
  minor and patch bumps, instead of one per dependency
  ([#493](https://github.com/FalkorDB/falkordb-rs/pull/493))

## [0.12.2](https://github.com/FalkorDB/falkordb-rs/compare/v0.12.1...v0.12.2) - 2026-12-21

## [0.12.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.12.0...v0.12.1) - 2026-12-17

### Other

- Bump the `serde` crate (1.0.229 → 1.0.230), the `serde_json` crate (1.0.154 → 1.0.157), the
  `which` crate (8.0.6 → 8.0.7), the `sha2` crate (0.11.2 → 0.11.3) and, for tests, the `rstest`
  crate (0.29.0 → 0.29.1)
  ([#460](https://github.com/FalkorDB/falkordb-rs/pull/460))
  ([#462](https://github.com/FalkorDB/falkordb-rs/pull/462))
  ([#467](https://github.com/FalkorDB/falkordb-rs/pull/467))
  ([#471](https://github.com/FalkorDB/falkordb-rs/pull/471))
- Bump the `github/codeql-action` (`init` and `analyze`) GitHub Action (4.39.5 → 4.39.6, pinned
  SHA `915412f` → `8195958`), the `taiki-e/install-action` GitHub Action (2.90.12 → 2.91.1, pinned
  SHA `43dc658` → `062d828`) and the `MarcoIeni/release-plz-action` GitHub Action (0.5.148 →
  0.5.149, pinned SHA `66b324f` → `9e6a522`)
  ([#461](https://github.com/FalkorDB/falkordb-rs/pull/461))
  ([#466](https://github.com/FalkorDB/falkordb-rs/pull/466))
  ([#468](https://github.com/FalkorDB/falkordb-rs/pull/468))
  ([#471](https://github.com/FalkorDB/falkordb-rs/pull/471))
- Add a Nix flake with a `nix develop` shell for building and testing on NixOS (see
  `CONTRIBUTING.md`), and a CI job that runs `just nix-check` on every pull request
  ([#470](https://github.com/FalkorDB/falkordb-rs/pull/470))

## [0.12.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.11.4...v0.12.0) - 2026-12-06

### Changed

- **Breaking (behavior):** the `metrics` feature records through the `metrics` crate 0.25 instead
  of 0.24. A recorder built on `metrics` 0.24, such as one from `metrics-exporter-prometheus` 0.18
  or older, no longer sees the client's counters and histograms, and nothing reports an error.
  Install a recorder built on `metrics` 0.25, for example from `metrics-exporter-prometheus` 0.19 or
  newer
  ([#459](https://github.com/FalkorDB/falkordb-rs/pull/459))

### Fixed

- Keep the schema cache current after a graph is recreated with names that start with the old ones,
  for example when a graph is dropped and reloaded with fewer properties. The cache kept the old
  names, taking the new ones for an older version of the same graph, so every later query sent the
  old `SCHEMA_HASH` and the server sent the full names back with every reply. Decoding was never
  wrong, but each query paid for the names. The cache now takes the names in a reply whenever the
  request was sent with the hash the cache still holds, and skips only a reply that another one
  overtook. A batch keeps the names from the last of its replies that carried any
  ([#443](https://github.com/FalkorDB/falkordb-rs/issues/443))
  ([#444](https://github.com/FalkorDB/falkordb-rs/pull/444))

### Other

- Bump the `redis` crate (1.8.2 → 1.8.3), the `sha2` crate (0.11.1 → 0.11.2), the
  `github/codeql-action` (`init` and `analyze`) GitHub Action (4.39.3 → 4.39.5, pinned SHA
  `33d7b85` → `915412f`) and the `rojopolis/spellcheck-github-actions` GitHub Action (0.69.0 →
  1.0.0, pinned SHA `dad57fc` → `889755e`), combining the Dependabot updates from
  [#445](https://github.com/FalkorDB/falkordb-rs/pull/445) through
  [#449](https://github.com/FalkorDB/falkordb-rs/pull/449) into one change
  ([#451](https://github.com/FalkorDB/falkordb-rs/pull/451))

- Restore the nightly runs against the FalkorDB `edge` image, which have failed since Nov 27. Its
  builds report graph module version 999999, and two checks expected 6.x: `just
  check-server-line` stopped every integration, tokio and cluster job before its tests ran, and a
  unit test failed the coverage run. Both now accept 999999 for `edge`
  ([#452](https://github.com/FalkorDB/falkordb-rs/pull/452))
- Bump the `metrics` crate (0.24.6 → 0.25.1), the `backon` crate (1.6.0 → 1.7.0), the `sha2`
  crate (0.11.1 → 0.11.2), the `metrics-util` dev-dependency (0.20.4 → 0.21.0), the `approx`
  dev-dependency (0.5.1 → 0.7.0), the `taiki-e/install-action` GitHub Action (2.90.10 → 2.90.12,
  pinned SHA `893d6ee` → `43dc658`, now on every use) and the
  `rojopolis/spellcheck-github-actions` GitHub Action (1.0.0 → 1.0.1, pinned SHA `889755e` →
  `78be9db`), combining the Dependabot updates from
  [#446](https://github.com/FalkorDB/falkordb-rs/pull/446) and
  [#453](https://github.com/FalkorDB/falkordb-rs/pull/453) through
  [#458](https://github.com/FalkorDB/falkordb-rs/pull/458) into one change
  ([#459](https://github.com/FalkorDB/falkordb-rs/pull/459))

## [0.11.4](https://github.com/FalkorDB/falkordb-rs/compare/v0.11.3...v0.11.4) - 2026-11-26

### Added

- `FalkorClientBuilder::with_schema_hash`, on by default, controls whether queries send the
  `SCHEMA_HASH` argument (see the Fixed entry below). Turn it off only for a proxy that rejects
  or rewrites arguments it doesn't know
  ([#441](https://github.com/FalkorDB/falkordb-rs/pull/441))

### Fixed

- Decode the right label, relationship-type and property names after another client drops a graph
  and recreates it under the same key, on FalkorDB 6.2.0 or later. Compact replies name these by
  id, and a recreated graph reuses ids 0, 1, 2 for other names; the cached ids still looked known,
  so the client decoded them with the old names, without any error. Queries, procedure calls and
  batches now send `SCHEMA_HASH` with the hash of the names the client has cached, and the server
  sends the current names back whenever that hash is out of date, so each reply decodes with the
  names it was produced with. Those replies never fetch names with `DB.LABELS`,
  `DB.RELATIONSHIPTYPES` or `DB.PROPERTYKEYS`, which also saves the extra round trips, and the
  connection the sync client used to open for them. Older servers ignore the argument and the
  client works as before (FalkorDB#3757,
  [#439](https://github.com/FalkorDB/falkordb-rs/issues/439))
  ([#441](https://github.com/FalkorDB/falkordb-rs/pull/441))
- Read paths. FalkorDB sends a path's nodes and relationships as typed arrays of typed entities,
  and the client expected bare arrays, so any query returning a path failed with `ParsingArray`.
  The async row pre-scan now also finds the schema ids inside a path
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))
- Read `slowlog()` entries. FalkorDB sends five elements per entry (the fifth is the query's
  parameters), and the client required exactly four, so `slowlog()` failed whenever it had an
  entry to return, over either protocol. Over RESP3 the timestamp of an entry, a double, is read too
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))
- Read `vecf32` values over RESP3, which sends their elements as native doubles: a query
  returning a vector failed with `ParsingString`
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))
- Read `config_get` replies from FalkorDB 4.x over RESP3, which sends `ASYNC_DELETE`, `CMD_INFO`
  and `DELAY_INDEXING` as native boolean values: `config_get("*")` failed with `InvalidDataReceived`.
  They read as `ConfigValue::Int64` 1 or 0, as they do over RESP2
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))

### Other

- `udf_list`'s docs give the two shapes of its raw reply: FalkorDB 4.x over RESP3 sends each
  library as a map, other servers and RESP2 as a flat array of pairs
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))
- Restore the coverage report. Since the CI runners moved to Rust 1.100 (Nov 22), Cargo puts
  test binaries in a new build-dir layout that `cargo-llvm-cov` 0.8 doesn't search, so the report
  left out every unit test and Codecov showed about 30% instead of 96%. CI now installs
  `cargo-llvm-cov` 0.9.2, and `just coverage` fails if the report lacks the library's unit tests
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))
- CI runs the server-backed suites, standalone and cluster, against FalkorDB 4.x and 6.x, each
  over RESP2 and RESP3, and the standalone suite against 6.0.4 too. `FALKORDB_PROTOCOL` selects the
  protocol of the test connections, `just test-local-matrix` runs the whole matrix locally, and
  `just falkordb-image` / `just check-server-line` resolve and check each release line's server
  ([#440](https://github.com/FalkorDB/falkordb-rs/issues/440))
  ([#442](https://github.com/FalkorDB/falkordb-rs/pull/442))

## [0.11.3](https://github.com/FalkorDB/falkordb-rs/compare/v0.11.2...v0.11.3) - 2026-11-15

### Added

- The embedded server falls back to `valkey-server` when no `redis-server` is in `PATH`. Valkey
  installs its server under that name, so on a host with Valkey but not Redis the embedded client
  failed to start unless `redis_server_path` was set. Either server must be 8.0 or newer, and Valkey
  needs a FalkorDB 6.x module: Valkey reports itself to modules as Redis 7.2, which earlier modules
  refuse. The default module is older, so set `falkordb_version` to a 6.x release or
  `falkordb_module_path` to a 6.x module; FalkorDB 6.x modules are published for Linux only. When
  the module version is known, the embedded server on Valkey refuses an older one before starting,
  with an error that says how to choose a 6.x module. Startup errors now name the server binary in
  use instead of always saying `redis-server`
  ([#435](https://github.com/FalkorDB/falkordb-rs/pull/435))

### Fixed

- Detect a Redis Cluster or a Sentinel when FalkorDB runs inside Valkey. The client tells the
  deployment apart by the mode the server reports in `INFO server`, but it used to read only
  `redis_mode`. Valkey reports it as `server_mode` unless its `extended-redis-compatibility` option
  is on, so a cluster node was taken for a standalone server and every graph stored on another node
  failed with `MOVED`, and a Sentinel was sent graph commands it doesn't know. Either field is now
  read
  ([#431](https://github.com/FalkorDB/falkordb-rs/pull/431))
- Accept the `primary` and `replica` role names when the sync client resolves a Sentinel's master
  or replica. Each candidate node is asked its role, and only `master` or `slave` was accepted.
  Redis and Valkey still answer with those, but both now say primary and replica elsewhere, so a
  server that switched would have left the client finding no master or replica. The async client's
  Sentinel connections, primary and replica alike, are resolved by redis-rs, which still accepts
  only `master` and `slave`
  ([#433](https://github.com/FalkorDB/falkordb-rs/pull/433))

## [0.11.2](https://github.com/FalkorDB/falkordb-rs/compare/v0.11.1...v0.11.2) - 2026-11-09

### Fixed

- Stop the `tracing` feature panicking on the first query. Each query's fingerprint redacts
  literals with a regex that matched `true`, `false` and `null` case-insensitively with Unicode
  case folding, which needs the `regex` crate's `unicode-case` feature. This crate doesn't enable
  it, so unless another crate in the application's build did, the regex failed to compile and the
  first query panicked. The keywords now fold case in ASCII only, which is all they need, and word
  boundaries stay Unicode-aware. A new CI step runs queries through `falkordb` built as a plain
  dependency, without the dev-dependency (`proptest`) that enabled `unicode-case` in this crate's
  own tests and hid the panic ([#429](https://github.com/FalkorDB/falkordb-rs/pull/429), fixes
  [#421](https://github.com/FalkorDB/falkordb-rs/issues/421))
- Ride out GitHub outages when the `embedded-bundle` feature downloads the FalkorDB module at build
  time. A download that hits a network error (an unresolved host, a refused connection, a failed TLS
  handshake, a timeout, or a transfer cut short) or gets a 408, 429 or 5xx is now retried after 5,
  10, 20, 40, 80 and 160 seconds, within ten minutes in all, instead of failing the build after
  curl's own few seconds of retries; any other failure, such as a 404 for an unknown version or an
  untrusted certificate, still stops the build at once
  ([#430](https://github.com/FalkorDB/falkordb-rs/pull/430))

### Other

- Point the library tests and `resources/populate_graph.py` at `FALKORDB_HOST` and
  `FALKORDB_PORT`, as the integration tests already were, instead of always `127.0.0.1:6379`, and
  stop `test_get_config_all` requiring the server's `THREAD_COUNT` to equal the CPU count of the
  machine running the tests ([#430](https://github.com/FalkorDB/falkordb-rs/pull/430))

## [0.11.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.11.0...v0.11.1) - 2026-11-03

### Other

- Bump the `redis` crate (1.7.1 → 1.8.0), the `rustls` crate (0.23.45 → 0.23.46), the
  `MarcoIeni/release-plz-action` GitHub Action (0.5.144 → 0.5.147, pinned SHA `8b5bf23` →
  `f67a7e7`) and the `rojopolis/spellcheck-github-actions` GitHub Action (0.66.0 → 0.68.0, pinned
  SHA `c1934c5` → `f2df388`), and make the `copy_graph` tests re-issue the copy when the server
  answers `could not fork` while busy forking for a parallel test
  ([#419](https://github.com/FalkorDB/falkordb-rs/pull/419))

## [0.11.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.5...v0.11.0) - 2026-10-25

### Added

- Support Redis Cluster deployments. Point the client at any node of the cluster: it detects the
  cluster while it is built and sends each graph command to the node that owns the graph's hash
  slot, on the sync client and both async connection strategies. `list_graphs` asks every primary
  and merges their graph names instead of listing a single node's, and `config_set` and the UDF
  load, delete and flush commands run on every primary. `copy_graph` needs both names to share a
  hash tag on a cluster, as its docs now say, and the `CROSSSLOT` error it gets otherwise carries a
  mitigation hint suggesting one. New connections can start from any node the cluster reported
  while the client was built, not only the configured one. A cluster accepts TLS from a
  `rediss://` URL and refuses TLS settings made on the connection info, which the redis-rs cluster
  client cannot take from it. Connecting to the cluster, including
  the node connections opened again while queries run, is bounded by the connect timeout and each
  query by the response timeout, `with_max_inflight` caps every node connection of a multiplexed
  client, and a batch reports each query's error on its own, as on a single node (a sync batch
  takes a round trip per query). The redis-rs cluster client can send a write again when a node
  connection drops, or on the sync client when the reply misses the response timeout, as the crate
  docs now explain ([#402](https://github.com/FalkorDB/falkordb-rs/pull/402))

### Changed

- **Breaking (behavior):** a procedure call accepts only a procedure name made of Cypher
  identifiers joined by dots, such as `db.labels`, and `with_yields` only Cypher identifiers.
  Anything else, including a `YIELD x AS y` alias, a quoted procedure name or a clause added after
  either, now fails with the new `FalkorDBError::InvalidIdentifier` when `execute()` is called,
  before anything is sent ([#414](https://github.com/FalkorDB/falkordb-rs/pull/414))
- **Breaking:** `ExecutionPlan` and `Operation` are now `Send` and `Sync`, so a plan from
  `AsyncGraph::explain` or `AsyncGraph::profile` can be held across an `.await` or moved into
  `tokio::spawn`. They share operations through `Arc` instead of `Rc`: `Operation::children`,
  `ExecutionPlan::operations` and `ExecutionPlan::operation_tree` hold `Arc<Operation>` now, so
  code that names `Rc<Operation>` must name `Arc<Operation>` instead
  ([#411](https://github.com/FalkorDB/falkordb-rs/pull/411))
- Require Rust 1.95 or newer, which the `parking_lot` 0.13 dependency needs, and declare it as the
  crate's `rust-version`, so Cargo's MSRV-aware resolver (the default for edition 2024 projects)
  keeps projects on an older compiler on an earlier release
  ([#410](https://github.com/FalkorDB/falkordb-rs/pull/410))

### Fixed

- Stop the names given to the index and procedure helpers from breaking or rewriting the query.
  `create_index`, `drop_index` and the helpers built on them wrote label, relationship type and
  property names into the query as given, so a name with a space, such as `first name`, was a
  syntax error, and a crafted label could point the index at another label. Such names are now
  quoted (`` `first name` ``), and only a name that can't be quoted fails, with the new
  `FalkorDBError::InvalidIdentifier` and before anything is sent: an empty one, or one containing
  a `` ` `` or a NUL byte. An index with no properties fails with the new
  `FalkorDBError::EmptyIndexProperties`. Procedure calls wrote the procedure and `YIELD` column
  names as given too, so either could add clauses to the call, even one deleting every node; both
  are now checked, as the Changed section describes. The range index `DROP INDEX` query also loses
  its doubled space and lowercase `for` ([#414](https://github.com/FalkorDB/falkordb-rs/pull/414))
- Read a `config_get` reply that holds exactly two options as two options. A single option comes
  back as a `[name, value]` pair and several as an array of pairs, and the parser told them apart
  by length, so two options looked like one pair and failed with `ParsingString`
  ([#413](https://github.com/FalkorDB/falkordb-rs/pull/413))
- Keep literals out of the `db.query.fingerprint` span field. Redaction now reads the query in one
  pass that keeps quoted identifiers whole. A quote inside an identifier or a comment, as in the
  label `` `it's` ``, opened a string that ran to the next quote, so the literal after it was hashed
  as written; identifiers that look like literals (`` `true` ``, `` `123` ``) were redacted; and hex
  and octal numbers, and the exponent of numbers such as `1e-5`, went into the hash too. Comments
  and runs of whitespace now count as a single space, so tagging a query with a comment doesn't
  change its fingerprint ([#412](https://github.com/FalkorDB/falkordb-rs/pull/412))
- Read each execution plan step's depth from its leading indentation alone, and attach every
  operation to its parent. Four spaces in a row inside an argument (a label written `` `a    b` ``,
  say) counted as a level of indentation, so `explain` and `profile` failed with
  `CorruptExecutionPlan` or nested the operation under the wrong parent, and every child after an
  operation's first, such as the second scan of a Cartesian Product, was missing from
  `operation_tree()` and `operations()`. A plan with an indented or a second root, or with
  indentation that isn't a whole number of levels, is rejected as corrupt instead of being
  misread. Execution times written as integers or with an exponent parse too, and the regular
  expressions that read the statistics are compiled once instead of for every operation
  ([#411](https://github.com/FalkorDB/falkordb-rs/pull/411))
- Report a server's error reply as an error for every command. redis-rs hands error replies back
  as ordinary values and only query replies were checked for one, so `copy_graph`, `delete`,
  `config_set`, the UDF commands and every other command whose reply isn't a result set
  reported success when the server refused it; for example, deleting or copying a graph that
  doesn't exist now returns the server's error. Error messages also keep the server's whole
  text (`Division by zero` instead of `by zero`), so the `query timed out` mitigation hint now
  matches real timeouts, and a `CLUSTERDOWN` or `MASTERDOWN` reply is a `ConnectionDown` error,
  as it already was when it arrived as a transport error. The UDF tests and the `udf_usage`
  example now use the FalkorDB UDF format (`falkor.register`); they had been loading nothing
  ([#401](https://github.com/FalkorDB/falkordb-rs/pull/401))
- Never hand a dead pooled connection to the next command. When a command failed with
  `ConnectionDown` and no replacement connection could be opened (for example while the server
  was restarting), the dead connection went back into the pool, so the first command after the
  server recovered failed again. The pool slot now goes back empty, without shrinking the pool,
  and the next command on it opens a fresh connection; with the `tracing` feature, a failed
  reconnect is logged as a warning with the underlying connection error, since callers only see
  `NoConnection`. `redis_info` gets the same dead-connection recovery as other commands, and
  multiplexed async borrows no longer take a needless replacement handle on `ConnectionDown`,
  since their `ConnectionManager` reconnects on its own
  ([#400](https://github.com/FalkorDB/falkordb-rs/pull/400))
- Apply `with_connect_timeout` and `with_response_timeout` to synchronous connections (direct,
  Sentinel-resolved primary, Sentinel-resolved replica, and the synchronous Sentinel topology
  probe during `build`) instead of ignoring both deadlines on sync clients, and forward
  `with_tcp_settings` / `with_tcp_keepalive` onto `SentinelNodeConnectionInfo` so Sentinel-resolved
  master and replica TCP connections inherit the configured socket options. With `native-tls`
  and no `rustls`, a TLS handshake still stalled at the connect timeout is left to finish on a
  helper thread; while 16 such handshakes are outstanding, new native-TLS connects fail fast
  ([#399](https://github.com/FalkorDB/falkordb-rs/pull/399))
- Quote `unixsocket`, `dir`, and `dbfilename` directives in the `EmbeddedServer` Redis
  configuration so paths containing spaces, quotes, backslashes, or non-ASCII bytes do not fail
  to start or inject extra directives, and clean up the auto-created `falkordb_sock_*` temporary
  directory on startup failure and on drop when a custom `db_dir` is used without an explicit
  `socket_path` ([#396](https://github.com/FalkorDB/falkordb-rs/pull/396))
- Decode `RowStream` rows lazily on demand inside `poll_next` (and `into_values_lossy`) instead
  of eagerly parsing every row into a `Row` during `execute().await`, and snapshot `GraphSchema`
  under a shared read lock in `AsyncGraph::parse_with_schema` so concurrent async queries no
  longer serialize behind an exclusive write lock when the schema cache is warm
  ([#398](https://github.com/FalkorDB/falkordb-rs/pull/398))
- Propagate element parse errors in `parse_config_hashmap`, `redis_value_as_untyped_string_vec`,
  and index field-type parsing (`parse_types_map`) instead of silently dropping malformed entries
  via `Iterator::flat_map` over `Result`
  ([#397](https://github.com/FalkorDB/falkordb-rs/pull/397))
- Refresh the `AsyncGraph` schema cache asynchronously over a pooled connection instead of
  blocking a Tokio worker with `block_in_place` over a fresh synchronous connection while
  holding the `GraphSchema` write lock. `FalkorAsyncClient` and `AsyncGraph` now work on the
  Tokio `current_thread` runtime as well as the multi-thread scheduler
  ([#394](https://github.com/FalkorDB/falkordb-rs/pull/394))

### Other

- Bump the `parking_lot` crate (0.12.5 → 0.13.0, bringing `lock_api` 0.5.0, `parking_lot_core`
  0.10.0, `redox_syscall` 0.9.5 and `smallvec` 1.16.4), the `tokio` crate (1.53.3 → 1.54.1), the
  `libc` crate (0.2.190 → 0.2.191), the `github/codeql-action` (`init` and `analyze`) GitHub
  Action (4.39.0 → 4.39.1, pinned SHA `6f2ac81` → `9b32540`), the `MarcoIeni/release-plz-action`
  GitHub Action (0.5.142 → 0.5.144, pinned SHA `8921286` → `8b5bf23`) and the
  `Swatinem/rust-cache` GitHub Action (2.9.2 → 2.9.3, pinned SHA `6323deb` → `d1527c8`),
  combining the Dependabot updates from [#403](https://github.com/FalkorDB/falkordb-rs/pull/403)
  through [#409](https://github.com/FalkorDB/falkordb-rs/pull/409) into one change
  ([#410](https://github.com/FalkorDB/falkordb-rs/pull/410))

## [0.10.5](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.4...v0.10.5) - 2026-10-19

### Other

- Bump the `tokio` crate (1.53.1 → 1.53.3), the `sha2` crate (0.11.0 → 0.11.1), the `redis` crate
  (1.7.0 → 1.7.1), the `thiserror` crate (2.0.20 → 2.0.21), the `libc` crate (0.2.189 →
  0.2.190), the `serde_json` crate (1.0.151 → 1.0.154), the `proptest` crate (1.11.0 → 1.12.0),
  the `rustls` crate (0.23.37 → 0.23.45), the `xxhash-rust` crate (0.8.15 → 0.8.19), the
  `github/codeql-action` (`init` and `analyze`) GitHub Action (4.38.0 → 4.39.0, pinned SHA
  `24c5418` → `6f2ac81`) and the `MarcoIeni/release-plz-action` GitHub Action (0.5.138 →
  0.5.142, pinned SHA `18641b6` → `8921286`), combining the Dependabot updates from
  [#374](https://github.com/FalkorDB/falkordb-rs/pull/374) through
  [#379](https://github.com/FalkorDB/falkordb-rs/pull/379) into one change
  ([#381](https://github.com/FalkorDB/falkordb-rs/pull/381))
- Title Cargo bumps from Dependabot `fix:` so they match the `release_commits` filter in
  `release-plz.toml` and actually cut a release, and rename bumps of crates that appear only in
  `[dev-dependencies]` to `build:` with a small workflow, since Dependabot has no
  `prefix-development` option for Cargo ([#380](https://github.com/FalkorDB/falkordb-rs/pull/380))

## [0.10.4](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.3...v0.10.4) - 2026-09-23

### Added

- `FalkorClientBuilder::with_connect_timeout` sets a deadline for connection setup on async
  connections, separately from the query deadline set by
  [`with_response_timeout`](https://docs.rs/falkordb/latest/falkordb/struct.FalkorClientBuilder.html#method.with_response_timeout).
  It bounds everything that must finish before a connection can serve a query — establishing
  the connection, and the one-off topology probe `build` performs — but never a query's own
  reply, so callers can demand quick answers from queries without making the client
  impossible to construct on a momentarily slow server. This mirrors the separation redis-rs
  and the other FalkorDB and Redis clients all make. It defaults to the newly exported
  `DEFAULT_CONNECT_TIMEOUT` (ten seconds), which is orders of magnitude above a healthy
  handshake yet stops a server that accepts the connection and then goes silent from hanging
  client construction forever; pass `None` to restore the previous unbounded behavior
  ([#360](https://github.com/FalkorDB/falkordb-rs/pull/360))

### Fixed

- Stop policing Sentinel detection with the configured response timeout, so a short timeout no
  longer prevents the async client from being constructed. `FalkorClientBuilder::build` probes
  the server with `INFO` to detect a Sentinel deployment, and that probe inherited the
  response timeout set through
  [`with_response_timeout`](https://docs.rs/falkordb/latest/falkordb/struct.FalkorClientBuilder.html#method.with_response_timeout)
  — turning "a query must answer within X" into "the client must finish connecting within X".
  Whenever the handshake and probe were slower than the timeout, `build` failed with
  `ConnectionDown` and the client could not be created at all. The probe now uses its own
  deadline — the connect timeout described below — so it still bounds a server that goes
  silent after the handshake without rejecting a healthy but momentarily slow one. This was
  also the cause
  of the intermittent `test_default_response_timeout_imposes_no_client_deadline` failures on
  the daily `edge` coverage run: the client, not FalkorDB, was at fault
  ([#359](https://github.com/FalkorDB/falkordb-rs/pull/359))

### Other

- Bump the `redis` crate (1.5.0 → 1.7.0), the `which` crate (8.0.5 → 8.0.6), the `futures`
  and `futures-core` crates (0.3.33 → 0.3.34), the `thiserror` crate (2.0.19 → 2.0.20), the
  `MarcoIeni/release-plz-action` GitHub Action (0.5.131 → 0.5.132, pinned SHA `2eb1d8b` →
  `b5543c1`), the `actions/deploy-pages` GitHub Action (5.0.0 → 5.0.1, pinned SHA `cd2ce8f`
  → `368f825`), the `github/codeql-action` (`init` and `analyze`) GitHub Action (4.37.6 /
  4.37.7 → 4.37.9, pinned SHA `5595cca` / `ff2f1c6` → `cdf488f`) and the
  `rojopolis/spellcheck-github-actions` GitHub Action (0.64.0 → 0.66.0, pinned SHA `26a39cd`
  → `c1934c5`), combining the Dependabot updates from
  [#337](https://github.com/FalkorDB/falkordb-rs/pull/337),
  [#338](https://github.com/FalkorDB/falkordb-rs/pull/338),
  [#339](https://github.com/FalkorDB/falkordb-rs/pull/339),
  [#341](https://github.com/FalkorDB/falkordb-rs/pull/341),
  [#345](https://github.com/FalkorDB/falkordb-rs/pull/345),
  [#346](https://github.com/FalkorDB/falkordb-rs/pull/346),
  [#347](https://github.com/FalkorDB/falkordb-rs/pull/347),
  [#348](https://github.com/FalkorDB/falkordb-rs/pull/348),
  [#349](https://github.com/FalkorDB/falkordb-rs/pull/349) and
  [#350](https://github.com/FalkorDB/falkordb-rs/pull/350) into one change
  ([#351](https://github.com/FalkorDB/falkordb-rs/pull/351))

- Make the `test_explain` and `test_profile` tests tolerate FalkorDB dropping the `Results`
  root operation from `GRAPH.EXPLAIN` / `GRAPH.PROFILE` output. The nightly `edge` coverage
  run had been failing on this since the planner change landed; the tests now assert on the
  operations below that root, so they pass against both current releases and `edge`. The
  client itself needed no change — plan parsing already handles either shape
  ([#343](https://github.com/FalkorDB/falkordb-rs/pull/343))

- Bump the `redis` crate (1.4.1 → 1.5.0), the `rojopolis/spellcheck-github-actions` GitHub
  Action (0.63.0 → 0.63.1, pinned SHA `e619e00` → `b1a70f1`) and the `github/codeql-action`
  (`init` and `analyze`) GitHub Action (4.37.3 → 4.37.4, pinned SHA `e4fba86` → `f205ea1`),
  combining the Dependabot updates from
  [#323](https://github.com/FalkorDB/falkordb-rs/pull/323),
  [#324](https://github.com/FalkorDB/falkordb-rs/pull/324),
  [#325](https://github.com/FalkorDB/falkordb-rs/pull/325) and
  [#326](https://github.com/FalkorDB/falkordb-rs/pull/326) into one change
  ([#327](https://github.com/FalkorDB/falkordb-rs/pull/327))

- Bump the `tokio` crate (1.53.0 → 1.53.1), the `libc` crate (0.2.186 → 0.2.189), the
  `thiserror` crate (2.0.18 → 2.0.19), the `serde_json` crate (1.0.150 → 1.0.151), the
  `actions/checkout` GitHub Action (7.0.0 → 7.0.1, pinned SHA `9c091bb` → `3d3c42e`) and the
  `github/codeql-action` (`init` and `analyze`) GitHub Action (4.37.1 → 4.37.3, pinned SHA
  `7188fc3` → `e4fba86`), combining the Dependabot updates from
  [#315](https://github.com/FalkorDB/falkordb-rs/pull/315),
  [#316](https://github.com/FalkorDB/falkordb-rs/pull/316),
  [#317](https://github.com/FalkorDB/falkordb-rs/pull/317),
  [#318](https://github.com/FalkorDB/falkordb-rs/pull/318),
  [#319](https://github.com/FalkorDB/falkordb-rs/pull/319),
  [#320](https://github.com/FalkorDB/falkordb-rs/pull/320) and
  [#321](https://github.com/FalkorDB/falkordb-rs/pull/321) into one change, and allow the
  temporary `syn` 2/3 duplication that `thiserror` 2.0.19 introduces in the `cargo deny` bans
  check ([#322](https://github.com/FalkorDB/falkordb-rs/pull/322))

- Bump the `futures` and `futures-core` crates (0.3.32 → 0.3.33), the `serde` crate
  (1.0.228 → 1.0.229), the `redis` crate (1.4.0 → 1.4.1), the `tokio` crate (1.52.3 → 1.53.0) and
  the `github/codeql-action` (`init` and `analyze`) GitHub Action (4.37.0 → 4.37.1, pinned SHA
  `99df26d` → `7188fc3`), combining the Dependabot updates from
  [#307](https://github.com/FalkorDB/falkordb-rs/pull/307),
  [#308](https://github.com/FalkorDB/falkordb-rs/pull/308),
  [#309](https://github.com/FalkorDB/falkordb-rs/pull/309),
  [#310](https://github.com/FalkorDB/falkordb-rs/pull/310),
  [#311](https://github.com/FalkorDB/falkordb-rs/pull/311),
  [#312](https://github.com/FalkorDB/falkordb-rs/pull/312) and
  [#313](https://github.com/FalkorDB/falkordb-rs/pull/313) into one change so the `init` and
  `analyze` steps stay pinned to the same `github/codeql-action` version
  ([#314](https://github.com/FalkorDB/falkordb-rs/pull/314))

## [0.10.3](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.2...v0.10.3) - 2026-07-16

### Added

- `FalkorClientBuilder::with_response_timeout(Option<Duration>)` to configure an optional
  client-side response timeout for async connections. It defaults to `None` (no client-side
  deadline) — matching `falkordb-py`'s `socket_timeout` — so the server's `TIMEOUT` /
  `TIMEOUT_DEFAULT` configuration governs how long a query may run
  ([#297](https://github.com/FalkorDB/falkordb-rs/pull/297))

### Fixed

- Override the built-in 500ms default response timeout that `redis-rs 1.x` applies to every async
  connection path (multiplexed, sentinel, replica, and `ConnectionManager`). Queries that took
  longer than 500ms (for example `LOAD CSV`, deep traversals, or heavy aggregations) previously
  failed client-side with a spurious connection error while the server kept executing them, and
  the ensuing retries could duplicate writes. The response timeout is now unset by default
  ([#297](https://github.com/FalkorDB/falkordb-rs/pull/297))

### Other

- Bump the `github/codeql-action` (`init` and `analyze`, 4.36.2 → 4.36.3) and
  `rojopolis/spellcheck-github-actions` (0.62.0 → 0.63.0) GitHub Actions, combining the Dependabot
  updates from [#289](https://github.com/FalkorDB/falkordb-rs/pull/289),
  [#290](https://github.com/FalkorDB/falkordb-rs/pull/290) and
  [#291](https://github.com/FalkorDB/falkordb-rs/pull/291) into one change so the `init` and
  `analyze` steps stay pinned to the same `github/codeql-action` version
  ([#292](https://github.com/FalkorDB/falkordb-rs/pull/292))
- Bump the `github/codeql-action` (`init` and `analyze`, 4.36.3 → 4.37.0) GitHub Actions and the
  `regex` crate (1.12.4 → 1.13.0), combining the Dependabot updates from
  [#293](https://github.com/FalkorDB/falkordb-rs/pull/293),
  [#294](https://github.com/FalkorDB/falkordb-rs/pull/294) and
  [#295](https://github.com/FalkorDB/falkordb-rs/pull/295) into one change so the `init` and
  `analyze` steps stay pinned to the same `github/codeql-action` version
  ([#296](https://github.com/FalkorDB/falkordb-rs/pull/296))
- Add a `PR title format` CI gate (`just check-pr-title`, in `spellcheck.yml`) that rejects a
  pull-request title which isn't a Conventional Commit, so a `fix` / `feat` / `docs` change is
  titled to match `release-plz`'s `release_commits` and actually cuts a release (PR #297's
  non-conventional title matched nothing and released nothing). Also sets a Conventional-Commit
  `commit-message` prefix for Dependabot and documents the rule in
  `.github/copilot-instructions.md` ([#298](https://github.com/FalkorDB/falkordb-rs/pull/298))
- Bump the `redis` crate (1.3.0 → 1.4.0), the `regex` crate (1.13.0 → 1.13.1), the `which` crate
  (8.0.4 → 8.0.5) and the `MarcoIeni/release-plz-action` GitHub Action (0.5.130 → 0.5.131),
  combining the Dependabot updates from
  [#301](https://github.com/FalkorDB/falkordb-rs/pull/301),
  [#302](https://github.com/FalkorDB/falkordb-rs/pull/302),
  [#303](https://github.com/FalkorDB/falkordb-rs/pull/303) and
  [#304](https://github.com/FalkorDB/falkordb-rs/pull/304) into one change

## [0.10.2](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.1...v0.10.2) - 2026-07-05

### Fixed

- Derive `Clone` for `FalkorAsyncClient`, matching `FalkorSyncClient` and its own thread-safety
  documentation, which already stated the client can be cloned and shared across threads
  ([#287](https://github.com/FalkorDB/falkordb-rs/pull/287))

## [0.10.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.10.0...v0.10.1) - 2026-06-29

### Other

- Added a "Dev Log" technical blog under `blog/`, built with [Zola](https://www.getzola.org/) and
  deployed to GitHub Pages. Every Rust snippet in a post is a real `examples/*.rs` / `benches/*.rs`
  file that CI already compiles, copied in verbatim at build time by `just blog-sync`, so the
  published code cannot drift from the crate; the async connection-strategy benchmark figures are a
  dated, reproducible sample run (`just bench-export`). Adds `just blog-build` / `blog-serve` /
  `blog-check` recipes, a `check-blog` pull-request gate, a Pages deploy workflow, and a `Blog`
  spellcheck task. The release workflow skips blog-only pushes (`paths-ignore`), so blog edits
  don't cut a crate release ([#279](https://github.com/FalkorDB/falkordb-rs/pull/279))

## [0.10.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.9.0...v0.10.0) - 2026-06-23

### Added

- Build-time embedded-module bundling via a new `embedded-bundle` feature. A `build.rs` fetches the
  FalkorDB `falkordb.so` module for the build target at **compile time** and embeds it in the binary
  (`include_bytes!`), so the embedded server starts with **no runtime network access** — for
  network-isolated deployments. Build-time environment variables control the bundle:
  `FALKORDB_EMBEDDED_MODULE_VERSION` (release tag; defaults to a pinned version),
  `FALKORDB_EMBEDDED_MODULE_PLATFORM` (asset override for distro-specific Linux targets),
  `FALKORDB_EMBEDDED_MODULE_PATH` (embed a local `.so` for fully offline builds) and
  `FALKORDB_EMBEDDED_MODULE_SHA256` (required to embed a non-default downloaded version). Adds
  `EmbeddedServer::bundled_module_version()` / `bundled_module_platform()` accessors and a new
  `embedded-core` feature for the shared embedded logic. The embedded server now also pre-flights
  `redis-server --version` and fails early when it is older than the required 8.0
  ([#278](https://github.com/FalkorDB/falkordb-rs/pull/278))
- Opt-in replica routing for read-only queries via a new `ReadPreference` enum (`Primary`, the
  default, and `PreferReplica`). Set a client-wide default with
  `FalkorClientBuilder::with_read_preference`, or override per request with the `with_read_preference`
  method (and `prefer_replica()` / `primary_only()` shortcuts) on `QueryBuilder`,
  `ProcedureQueryBuilder` and `BatchBuilder`. Adds `FalkorSyncClient`/`FalkorAsyncClient` accessors
  `replica_reads_available()` (whether replica connections exist) and `read_preference()` (the
  client default) ([#277](https://github.com/FalkorDB/falkordb-rs/pull/277))

### Changed

- **Breaking (behavior):** read-only queries (`ro_query` / `call_procedure_ro`) and all-read batches
  now run on the **primary by default** instead of being routed to a replica automatically. Replicas
  apply writes only after the primary, so replica reads can be stale; routing them is now opt-in for
  accuracy. **To restore the previous replica offload, build the client with
  `.with_read_preference(ReadPreference::PreferReplica)`** (or opt in per request with
  `prefer_replica()`). Requesting a replica for a writable query, procedure or batch now fails with
  the new `FalkorDBError::ReadPreferenceNotReadOnly`. See the
  [0.10 migration guide](https://github.com/FalkorDB/falkordb-rs/blob/main/docs/migrating-to-0.10.md)
  ([#277](https://github.com/FalkorDB/falkordb-rs/pull/277))
- **Deprecated:** `FalkorSyncClient::reads_from_replicas` and `FalkorAsyncClient::reads_from_replicas`
  in favor of `replica_reads_available()` (replica capability) plus `read_preference()` (the routing
  policy), since a replica pool can now exist without reads being routed to it
  ([#277](https://github.com/FalkorDB/falkordb-rs/pull/277))

### Other

- The `README.md` is now generated from the crate-level `//!` documentation in `src/lib.rs` with
  [`cargo-rdme`](https://github.com/orium/cargo-rdme) (run `just readme`; a `check-readme` CI drift
  gate keeps it in sync). GitHub now syntax-highlights the Rust code blocks in the README and no
  longer shows the hidden `#` doctest lines, while those blocks still compile as doctests from the
  crate docs ([#275](https://github.com/FalkorDB/falkordb-rs/pull/275))
- Bump dependencies: `sha2` 0.10 → 0.11 and `which` 8.0.3 → 8.0.4 (runtime, `embedded` feature),
  `criterion` 0.5 → 0.8, `libc` 0.2.183 → 0.2.186 and `serde_json` 1.0.149 → 1.0.150
  (`dev-dependencies`), plus the `actions/checkout` (v6 → v7) and
  `rojopolis/spellcheck-github-actions` (0.61.0 → 0.62.0)
  GitHub Actions ([#274](https://github.com/FalkorDB/falkordb-rs/pull/274))

## [0.9.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.9...v0.9.0) - 2026-06-21

### Added

- Decode FalkorDB temporal values (`datetime`, `date`, `time`/`localtime`, `duration`) into the new
  typed `DateTime`, `Date`, `Time` and `Duration` values instead of surfacing them as `Unparseable`.
  Each exposes its scalar as a typed `Seconds` (`.seconds()`), and `DateTime`/`Duration` support a
  type-safe algebra (`DateTime - DateTime → Duration`, `DateTime ± Duration → DateTime`, and
  `Duration` add/subtract/negate) with overflow-checked `checked_*` variants; `Duration` also offers
  `.as_std_duration()` ([#265](https://github.com/FalkorDB/falkordb-rs/pull/265))
- Typed vector-index helpers `create_node_vector_index` / `create_edge_vector_index` (sync and
  async) plus a `VectorSimilarity` enum, so a correct `OPTIONS { dimension: N, similarityFunction:
  '…' }` clause is generated for you. Matching `create_node_vector_index_op` /
  `create_edge_vector_index_op` builders integrate with the wait ergonomics (`.wait()` blocks until
  the vector index is operational) ([#265](https://github.com/FalkorDB/falkordb-rs/pull/265))

### Fixed

- Vector index creation generated invalid Cypher (`OPTIONS { 'dimension':'4' }`) that FalkorDB
  rejected with a parse error; index `OPTIONS` now use unquoted identifier keys and emit numeric
  values (such as a vector `dimension`) unquoted, so vector indexes can actually be created
  ([#265](https://github.com/FalkorDB/falkordb-rs/pull/265))

### Changed

- **Breaking:** `FalkorValue` is now `#[non_exhaustive]` and gained `DateTime`, `Date`, `Time` and
  `Duration` variants. Exhaustive `match` expressions over a `FalkorValue` must add a wildcard
  (`_ => …`) arm ([#265](https://github.com/FalkorDB/falkordb-rs/pull/265))

## [0.8.9](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.8...v0.8.9) - 2026-06-20

### Other

- restructure the README into chapters with a table of contents, a Cargo feature-flags table, and a
  runnable-examples index ([#262](https://github.com/FalkorDB/falkordb-rs/pull/262))
- compile the README doctests and every example in CI so the documentation and examples can't
  silently drift ([#261](https://github.com/FalkorDB/falkordb-rs/pull/261))

## [0.8.8](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.7...v0.8.8) - 2026-06-19

### Other

- stop `release-plz` from emitting a duplicate Added section on release; it now only stamps the
  version header and entries are hand-written under the Unreleased section ([#258](https://github.com/FalkorDB/falkordb-rs/pull/258))

## [0.8.7](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.6...v0.8.7) - 2026-06-19

### Added

- record returned rows and server execution time on the execute span ([#255](https://github.com/FalkorDB/falkordb-rs/pull/255))
- add retry, in-flight and pool-wait observability signals ([#254](https://github.com/FalkorDB/falkordb-rs/pull/254))
- add optional `metrics` feature emitting bounded counters and histograms ([#253](https://github.com/FalkorDB/falkordb-rs/pull/253))
- enrich tracing spans with structured fields and a redacting query fingerprint ([#252](https://github.com/FalkorDB/falkordb-rs/pull/252))
- add opt-in RetryPolicy for transient connection failures ([#250](https://github.com/FalkorDB/falkordb-rs/pull/250))
- Optional `metrics` feature: emits per-operation counters, histograms and a gauge through the
  [`metrics`](https://docs.rs/metrics) facade (so the application installs any exporter) —
  `falkordb_queries_total`, `falkordb_query_duration_seconds`, `falkordb_query_errors_total`,
  `falkordb_retries_total`, `falkordb_connections_in_flight`, and `falkordb_connection_pool_wait_seconds`.
  All labels are **bounded, low-cardinality** (`command` allowlist, `operation`, `strategy`,
  `error_kind`, `route`); the graph name, query text and fingerprint are never used as labels. Retries
  also emit a low-cardinality `tracing` debug event. No-op until a recorder is installed.
- Observability: when the `tracing` feature is enabled, the query- and procedure-execution spans are
  enriched with structured, low-cardinality fields (named after the OpenTelemetry database semantic
  conventions): `db.system.name`, `db.namespace` (graph), `db.operation.name`, `db.falkordb.read_only`,
  `db.falkordb.strategy`, a privacy-safe `db.query.fingerprint`, and `error.type` on failure. The outer
  `execute` span additionally records `db.response.returned_rows` and `db.falkordb.server_time_ms` (the
  server's internal execution time, when reported). The raw query text and parameter values are
  **never** recorded by default — the fingerprint is a hash of the query with all literals redacted.
  Opt in to recording the raw Cypher (`db.query.text`) with the new
  `FalkorClientBuilder::with_query_logging(true)`.
- Opt-in, client-wide `RetryPolicy` that automatically re-issues *eligible* operations on *transient*
  connection failures with bounded backoff. **Disabled by default**, so existing behavior is
  byte-for-byte unchanged. Configure it on either builder with
  `FalkorClientBuilder::with_retry_policy(..)`; the available scope (`RetryScope::ReadOnly`) retries
  only read-only / idempotent operations, so enabling a policy never re-issues a write. New public
  types: `RetryPolicy`, `RetryScope`, `Backoff`. Backoff/jitter is powered internally by `backon`.

### Other

- require explicit human approval before merging to main ([#256](https://github.com/FalkorDB/falkordb-rs/pull/256))

## [0.8.6](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.5...v0.8.6) - 2026-06-18

### Added

- add FalkorDBError::mitigation_hint() for actionable error guidance ([#248](https://github.com/FalkorDB/falkordb-rs/pull/248))
- `FalkorDBError::mitigation_hint()` returns a short, actionable remediation hint for common,
  recognizable errors (or `None`). It is additive — `Display`/`Debug` and the raw message are
  unchanged — and hints are fixed `&'static str`s, so they never echo text from the underlying
  error.

## [0.8.5](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.4...v0.8.5) - 2026-06-18

### Added

- add an llms.txt AI-readable API surface with a drift gate ([#246](https://github.com/FalkorDB/falkordb-rs/pull/246))
- An `llms.txt` at the repository root ([#246](https://github.com/FalkorDB/falkordb-rs/pull/246)) —
  a curated, machine-readable summary of the public API, feature flags, idioms and pitfalls for AI
  coding assistants (the `llmstxt.org` convention). The narrative lives in `docs/llms.template.md`;
  the `## Public API` section is generated from `src/lib.rs`. Run `just llms` to regenerate it, and
  a `check-llms` CI gate keeps it from drifting as the public API changes.

## [0.8.4](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.3...v0.8.4) - 2026-06-18

### Other

- harden cargo network resilience and cache dependencies ([#244](https://github.com/FalkorDB/falkordb-rs/pull/244))

## [0.8.3](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.2...v0.8.3) - 2026-06-18

### Other

- add agent instructions for repository engineering conventions ([#242](https://github.com/FalkorDB/falkordb-rs/pull/242))
- check pull request titles for spelling before merge ([#241](https://github.com/FalkorDB/falkordb-rs/pull/241))

## [0.8.2](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.1...v0.8.2) - 2026-06-18

### Fixed

- *(test)* fix flaky copy-graph tests by retrying transient `ConnectionDown` ([#239](https://github.com/FalkorDB/falkordb-rs/pull/239))

## [0.8.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.8.0...v0.8.1) - 2026-06-18

### Added

- batch & pipelined execution (`graph.batch()`) ([#236](https://github.com/FalkorDB/falkordb-rs/pull/236))
- batch / pipelined execution: `graph.batch()` queues several queries and dispatches them over a
  single Redis pipeline in **one round-trip**, returning one result per query in submission order
  (`BatchResult = FalkorResult<Vec<BatchItemResult>>`, where `BatchItemResult =
  FalkorResult<QueryResult<Vec<Row>>>`). Queue with `query`/`ro_query` (or `push` an owned
  `BatchQuery`), set per-query params/timeout, then `execute()` (sync) / `execute().await` (async).
  A failing query (bad Cypher or a parameter that cannot be encoded) is isolated to its own slot;
  the rest still run. A pipeline is not a transaction. Available on both `SyncGraph` and `AsyncGraph`.

### Fixed

- surface `slowlog` parse errors instead of silently dropping entries ([#237](https://github.com/FalkorDB/falkordb-rs/pull/237))
- `slowlog()` (sync and async) now surfaces a parse error for a malformed entry instead of
  silently dropping it (the previous `flat_map` swallowed per-entry errors). Behavior for valid
  replies is unchanged.


## [0.8.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.7.0...v0.8.0) - 2026-06-17

### Added

- [**breaking**] async-native streaming results (Stream<Item = FalkorResult<Row>>) ([#234](https://github.com/FalkorDB/falkordb-rs/pull/234))

### Added

- [**breaking**] async-native streaming results: on the async client, `QueryResult::data` is now a
  `RowStream` — an owned `Stream<Item = FalkorResult<Row>>` that is `Send + 'static`. It can be
  moved into a spawned task and driven with the full `futures::StreamExt` / `TryStreamExt` toolbox
  (`.next().await`, `.try_collect().await`, `.map(..).buffer_unordered(n)`, etc.). With `serde`,
  `query_as::<T>()` yields a `TypedRowStream<T>` (a `Stream<Item = FalkorResult<T>>`).
- `RowStream::into_values_lossy`: opt-in escape hatch yielding `Vec<FalkorValue>` rows (mirrors the
  sync `LazyResultSet::into_values_lossy`).

### Changed

- **Not backward compatible (async only):** the async result iterator is now a `Stream`, not an
  `Iterator`. Pulling rows requires `.await` plus the relevant extension trait in scope
  (`use futures::StreamExt;` / `use futures::TryStreamExt;`). The synchronous client is unchanged
  (`LazyResultSet` is still a fallible `Iterator`). See the
  **[0.8 migration guide](docs/migrating-to-0.8.md)** for step-by-step upgrade instructions.
  Quick reference:

  | Before (≤ 0.7, async) | After (0.8, async) |
  | --- | --- |
  | `while let Some(row) = result.data.next() {` | `while let Some(row) = result.data.next().await {` (with `use futures::StreamExt;`) |
  | `result.data.collect::<FalkorResult<Vec<_>>>()` | `result.data.try_collect::<Vec<_>>().await` (with `use futures::TryStreamExt;`) |
  | wrap the graph in `Arc<Mutex<_>>` to share across tasks | clone the graph (cheap; shares the schema cache) |
  | `let result = graph.query(..).execute().await?;` borrowed the graph for the result's lifetime | the `RowStream` is owned (`Send + 'static`); move it into a task freely |

- **Not backward compatible (async only):** `AsyncGraph` now holds its schema cache behind a shared
  handle, so cloning an `AsyncGraph` shares one schema cache (previously each clone was independent).
  This makes concurrent streams from clones consistent and is what lets a cloned handle be used from
  a spawned task without `Arc<Mutex<_>>`.


## [0.7.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.6.0...v0.7.0) - 2026-06-17

### Added

- [**breaking**] header-aware Row API with fallible result iteration ([#232](https://github.com/FalkorDB/falkordb-rs/pull/232))

### Added

- header-aware result rows: the default `QueryResult::data` now yields `FalkorResult<Row>`, where
  a `Row` pairs the result header with that row's values. Columns can be read by name or index,
  untyped (`get`, `get_at`, `get_all`) or typed (`try_get::<T>`, `try_get_at::<T>`), plus
  `columns`, `len`, `is_empty`, `into_values`, `into_map`, and (with `serde`)
  `Row::deserialize::<T>`. Duplicate column aliases are handled explicitly (first-match `get`,
  every-match `get_all`, last-wins `into_map`).
- `FromFalkorValue`: a trait for strict, fallible conversion of a `FalkorValue` into a Rust type
  (scalars, graph entities, `Option<T>`, `Vec<T>`, `HashMap<String, T>`); the bound behind
  `Row::try_get`. Conversions never coerce silently; the one lossless widening allowed is
  `i64` → `f64` within `±2^53`.
- `LazyResultSet::into_values_lossy`: opt-in escape hatch that reproduces the pre-0.7
  `Iterator<Item = Vec<FalkorValue>>` behavior.
- new `FalkorDBError` variants: `MissingColumn`, `ColumnIndexOutOfBounds`, `RowShapeMismatch`,
  and `TypeError`.

### Changed

- **Not backward compatible:** the default result iterator (`QueryResult::data`, i.e.
  `LazyResultSet`) now yields `FalkorResult<Row>` instead of `Vec<FalkorValue>`. A row that fails
  to parse is surfaced as an `Err` (which you can `?` or `collect::<FalkorResult<Vec<Row>>>()`)
  rather than being silently swallowed into a `[FalkorValue::Unparseable]` row. `QueryResult::header`
  is now `Arc<[String]>` (was `Vec<String>`), shared cheaply with every `Row`. See the
  **[0.7 migration guide](docs/migrating-to-0.7.md)** for step-by-step upgrade instructions.
  Quick reference:

  | Before (≤ 0.6) | After (0.7) |
  | --- | --- |
  | `for row in result.data { /* row: Vec<FalkorValue> */ }` | `for row in result.data { let row = row?; /* row: Row */ }` |
  | `&row[i]` / `row.into_iter()` | `row.get_at(i)` / `row.into_values()` |
  | align columns by header index by hand | `row.try_get::<T>("alias")` |
  | a silently swallowed `Unparseable` row | a real `Err` you `?` or handle |
  | the old lossy `Vec<FalkorValue>` rows | `result.data.into_values_lossy()` |
  | `result.header: Vec<String>` | `result.header: Arc<[String]>` (`&result.header[..]` still works) |

## [0.6.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.5.0...v0.6.0) - 2026-06-17

### Added

- [**breaking**] type-safe, injection-proof query parameters ([#230](https://github.com/FalkorDB/falkordb-rs/pull/230)):
  `QueryBuilder::with_param`, `try_with_param`, `with_params`, and `with_raw_param`, backed by the
  sealed `IntoFalkorParam` / `IntoFalkorParams` traits and the `to_cypher_param` helper. Values
  (integers, floats, boolean values, strings, `Option`, arrays/`Vec`, string-keyed maps,
  `Point`/`Vec32`, `FalkorValue`) are encoded as escaped Cypher literals, and parameter names are
  validated.

### Changed

- **Not backward compatible:** `QueryBuilder::with_params` no longer takes
  `&HashMap<String, String>` of raw, pre-quoted values. Pass typed values instead — e.g.
  `.with_param("title", "The Matrix").with_param("year", 1999)` or
  `.with_params([("year", 1999)])`. String values are now encoded as Cypher *strings* (quoted and
  escaped); numbers that used to be passed as strings (`"30"`) should be passed as numbers (`30`),
  and any value that was a raw Cypher expression should use `with_raw_param`. Procedure-call
  arguments are likewise encoded safely.

## [0.5.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.4.0...v0.5.0) - 2026-06-17

### Added

- [**breaking**] self-contained embedded FalkorDB with platform detection and caching ([#226](https://github.com/FalkorDB/falkordb-rs/pull/226))

### Other

- use `cargo add` for install instructions ([#228](https://github.com/FalkorDB/falkordb-rs/pull/228))

## [0.4.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.3.0...v0.4.0) - 2026-06-17

### Added

- typed result mapping via `serde` ([#227](https://github.com/FalkorDB/falkordb-rs/pull/227)):
  an opt-in `serde` feature with `FalkorValue::deserialize_into` / `from_falkor_value`, a
  header-aware `QueryBuilder::query_as::<T>()` returning a `TypedLazyResultSet<T>`, and the
  `from_falkor_row` helper. Covered by property-based tests (run with `just proptest`).
- async client connection multiplexing via an explicit `ConnectionStrategy`
  (`Pooled` / `Multiplexed`), with `with_connection_strategy`, `with_max_inflight`, and a
  `connection_strategy()` accessor ([#224](https://github.com/FalkorDB/falkordb-rs/pull/224)).

### Changed

- **Not fully backward compatible:** the asynchronous client now defaults to
  `ConnectionStrategy::Multiplexed` instead of an exclusive borrow pool. This is
  source-compatible but behavior-changing. To keep the previous behavior, set it explicitly,
  e.g. `FalkorClientBuilder::new_async().with_connection_strategy(ConnectionStrategy::Pooled { size })`.
  Sentinel deployments transparently fall back to pooling.

## [0.3.0](https://github.com/FalkorDB/falkordb-rs/compare/v0.2.1...v0.3.0) - 2026-06-16

### Added

- route read-only queries to replica nodes via Sentinel ([#220](https://github.com/FalkorDB/falkordb-rs/pull/220))
- ergonomic builder API for waiting on background operations ([#221](https://github.com/FalkorDB/falkordb-rs/pull/221))
- *(builder)* expose TCP keepalive / TcpSettings ([#189](https://github.com/FalkorDB/falkordb-rs/pull/189))

### Other

- bump README install examples to 0.3.0 ([#222](https://github.com/FalkorDB/falkordb-rs/pull/222))
- Fix flaky test_copy_graph and make embedded tests pass on macOS ([#219](https://github.com/FalkorDB/falkordb-rs/pull/219))
- *(deps)* combine dependabot dependency bumps ([#218](https://github.com/FalkorDB/falkordb-rs/pull/218))
- *(deps)* combine dependabot bumps (codecov-action 7.0.0, which 8.0.3) ([#213](https://github.com/FalkorDB/falkordb-rs/pull/213))
- *(deps)* bump github/codeql-action from 4.36.0 to 4.36.2 ([#211](https://github.com/FalkorDB/falkordb-rs/pull/211))
- *(deps)* bump actions/checkout from 6.0.2 to 6.0.3 ([#209](https://github.com/FalkorDB/falkordb-rs/pull/209))
- *(deps)* bump cargo-deny-action to 2.0.20 and redis to 1.2.2 ([#208](https://github.com/FalkorDB/falkordb-rs/pull/208))
- *(deps)* combined dependabot updates ([#207](https://github.com/FalkorDB/falkordb-rs/pull/207))
- *(deps)* bump openssl in the cargo group across 1 directory ([#197](https://github.com/FalkorDB/falkordb-rs/pull/197))
- *(deps)* bump github/codeql-action from 4.35.2 to 4.35.3 ([#195](https://github.com/FalkorDB/falkordb-rs/pull/195))
- *(deps)* bump the cargo group across 1 directory with 2 updates
- *(deps)* combine all dependency updates ([#190](https://github.com/FalkorDB/falkordb-rs/pull/190))
- *(workflows)* pin GitHub Actions dependencies to commit SHAs ([#175](https://github.com/FalkorDB/falkordb-rs/pull/175))
- *(deps)* bump codecov/codecov-action from 5 to 6 ([#176](https://github.com/FalkorDB/falkordb-rs/pull/176))
- *(deps)* consolidate all dependency updates ([#177](https://github.com/FalkorDB/falkordb-rs/pull/177))

### Added

- Route read-only queries (`ro_query` / `call_procedure_ro`) to replica nodes
  when connected to a Redis Sentinel deployment with readable replicas. Adds
  `FalkorSyncClient::reads_from_replicas` / `FalkorAsyncClient::reads_from_replicas`
  to check whether replica routing is active. Fully backward compatible:
  deployments without replicas transparently fall back to the primary
  ([#127](https://github.com/FalkorDB/falkordb-rs/issues/127)).

## [0.2.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.2.0...v0.2.1) - 2026-01-18

### Other

- Update wordlist.txt
- release v0.2.0 ([#112](https://github.com/FalkorDB/falkordb-rs/pull/112))

## [0.2.0](https://github.com/FalkorDB/falkordb-rs/releases/tag/v0.2.0) - 2026-01-18

### Other

- update cargo lock ([#154](https://github.com/FalkorDB/falkordb-rs/pull/154))
- Expose UDF API for loading, listing, and managing user-defined functions ([#152](https://github.com/FalkorDB/falkordb-rs/pull/152))
- *(deps)* bump strum from 0.27.1 to 0.27.2
- Merge branch 'main' into dependabot/cargo/main/regex-1.12.2
- *(deps)* bump which from 7.0.3 to 8.0.0
- Merge branch 'main' into dependabot/cargo/main/thiserror-2.0.17
- Merge branch 'main' into dependabot/github_actions/main/actions/checkout-6
- *(deps)* bump actions/checkout from 4 to 6
- Fix cargo-deny action to skip advisory database check ([#146](https://github.com/FalkorDB/falkordb-rs/pull/146))
- Add support for embedded FalkorDB server with comprehensive test coverage ([#135](https://github.com/FalkorDB/falkordb-rs/pull/135))
- Update wordlist.txt
- Create spellcheck.yml ([#107](https://github.com/FalkorDB/falkordb-rs/pull/107))
- clean deny errors
- update deps

## [0.1.11](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.10...v0.1.11) - 2025-02-13

### Fixed

- fix deny errors and warns

### Other

- *(deps)* bump thiserror from 2.0.6 to 2.0.11 (#81)
- Fix example add mut to node ([#88](https://github.com/FalkorDB/falkordb-rs/pull/88))
- update lock file
- *(deps)* bump redis from 0.28.1 to 0.28.2
- Merge branch 'main' into dependabot/cargo/main/redis-0.28.1
- Update coverage.yml
- *(deps)* bump tokio from 1.42.0 to 1.43.0

## [0.1.10](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.9...v0.1.10) - 2024-12-10

### Fixed

- fix read only query builder ([#77](https://github.com/FalkorDB/falkordb-rs/pull/77))

### Other

- *(deps)* bump codecov/codecov-action from 4 to 5 (#71)

## [0.1.9](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.8...v0.1.9) - 2024-12-04

### Other

- Update dependencies ([#74](https://github.com/FalkorDB/falkordb-rs/pull/74))
- Fix async connection leak and co ([#72](https://github.com/FalkorDB/falkordb-rs/pull/72))

## [0.1.8](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.7...v0.1.8) - 2024-11-14

### Other

- Allow to trigger github workflow manually ([#68](https://github.com/FalkorDB/falkordb-rs/pull/68))
- Update version in readme

## [0.1.7](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.6...v0.1.7) - 2024-11-14

### Other

- Update coverage.yml ([#55](https://github.com/FalkorDB/falkordb-rs/pull/55))
- Add test for when sending cypher query with syntax error the result s… ([#67](https://github.com/FalkorDB/falkordb-rs/pull/67))
- Update dependencies ([#66](https://github.com/FalkorDB/falkordb-rs/pull/66))
- Pass redis error to upstream instead of sending the generic FalkorDBError::ParsingArray ([#64](https://github.com/FalkorDB/falkordb-rs/pull/64))

## [0.1.6](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.5...v0.1.6) - 2024-10-14

### Other

- Prepare for release v0.1.6
- Re add fields to FalkorIndex, test.
- Fix error message of ParsingArrayToStructElementCount
- Improve Vec32 parsing and add comprehensive tests
- Fix failing unit tests, add more vec32 test
- add support with the new vec32

## [0.1.5](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.4...v0.1.5) - 2024-08-15

### Fixed
- Update crates to avoid CVEs ([#35](https://github.com/FalkorDB/falkordb-rs/pull/35))

### Other
- crates io bug
- Update deny action
- Update redis and tokio version, and fix compatibility issues
- Update redis and tokio version, and fix compatibility issues
- Update README
- Remove deny from needs
- *(deps)* bump thiserror from 1.0.61 to 1.0.62 ([#30](https://github.com/FalkorDB/falkordb-rs/pull/30))
- *(deps)* bump strum from 0.26.2 to 0.26.3 ([#28](https://github.com/FalkorDB/falkordb-rs/pull/28))

## [0.1.4](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.3...v0.1.4) - 2024-06-20

### Fixed
- Use MIT license ([#25](https://github.com/FalkorDB/falkordb-rs/pull/25))

## [0.1.3](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.2...v0.1.3) - 2024-06-18

### Fixed
- Add codecov yaml
- outdated README

## [0.1.2](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.1...v0.1.2) - 2024-06-18

### Added
- Implement Async Graph API ([#23](https://github.com/FalkorDB/falkordb-rs/pull/23))
- implement QueryResult properly ([#19](https://github.com/FalkorDB/falkordb-rs/pull/19))

### Fixed
- Avert Parsing Latency By Rewriting Parser ([#22](https://github.com/FalkorDB/falkordb-rs/pull/22))

### Other
- *(deps)* bump regex from 1.10.4 to 1.10.5 ([#17](https://github.com/FalkorDB/falkordb-rs/pull/17))

## [0.1.1](https://github.com/FalkorDB/falkordb-rs/compare/v0.1.0...v0.1.1) - 2024-06-09

### Added
- LazyResultSet implementation, allowing one-by-one parsing ([#14](https://github.com/FalkorDB/falkordb-rs/pull/14))

### Fixed
- Update badges

## [0.1.0](https://github.com/FalkorDB/falkordb-rs/releases/tag/v0.1.0) - 2024-06-06

### Fixed
- Update readme file name before releasing, update job name ([#7](https://github.com/FalkorDB/falkordb-rs/pull/7))
- cleaned CI and fixed Code Coverage job, which was queued indefinitely ([#5](https://github.com/FalkorDB/falkordb-rs/pull/5))

### Other
- Fix doctests, some more code shrinking ([#9](https://github.com/FalkorDB/falkordb-rs/pull/9))
- Initial Development ([#1](https://github.com/FalkorDB/falkordb-rs/pull/1))
- gitignore
