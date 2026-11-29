/*
 * Copyright FalkorDB Ltd. 2023 - present
 * Licensed under the MIT License.
 */
#![recursion_limit = "256"]

//! Integration tests for FalkorDB client
//!
//! These tests require a running FalkorDB instance.
//! Set FALKORDB_HOST and FALKORDB_PORT environment variables to configure.
//! Default: localhost:6379

mod common;

use falkordb::{
    FalkorClientBuilder, FalkorConnectionInfo, FalkorDBError, FalkorResult, ReadPreference,
};

fn test_server_address() -> (String, u16) {
    let host = std::env::var("FALKORDB_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = std::env::var("FALKORDB_PORT")
        .unwrap_or_else(|_| "6379".to_string())
        .parse()
        .unwrap_or(6379);
    (host, port)
}

/// `falkor://` URL of the test server, without a protocol.
fn test_server_url() -> String {
    let (host, port) = test_server_address();
    format!("falkor://{host}:{port}")
}

/// Connection info for the test server over `FALKORDB_PROTOCOL` (see `common`).
fn get_test_connection_info() -> FalkorResult<FalkorConnectionInfo> {
    Ok(common::connection_info(
        &test_server_url(),
        common::test_protocol(),
    ))
}

#[test]
fn test_connection_info_speaks_the_requested_protocol() {
    // The helpers must select what FALKORDB_PROTOCOL names, and either protocol on request.
    #[allow(irrefutable_let_patterns)]
    let FalkorConnectionInfo::Redis(info) = get_test_connection_info().expect("connection info") else {
        panic!("a Redis connection");
    };
    assert_eq!(info.redis_settings().protocol(), common::test_protocol());
    for protocol in common::PROTOCOLS {
        #[allow(irrefutable_let_patterns)]
        let FalkorConnectionInfo::Redis(info) =
            common::connection_info(&test_server_url(), protocol)
        else {
            panic!("a Redis connection");
        };
        assert_eq!(info.redis_settings().protocol(), protocol);
    }
}

/// Whether the test endpoint is a Sentinel deployment, as declared by `FALKORDB_SENTINEL`.
fn endpoint_is_sentinel() -> bool {
    std::env::var("FALKORDB_SENTINEL")
        .map(|v| !v.is_empty() && v != "0" && v.to_lowercase() != "false")
        .unwrap_or(false)
}

fn skip_if_no_server() -> bool {
    // Check if we should skip tests
    std::env::var("SKIP_INTEGRATION_TESTS").is_ok()
}

#[test]
fn test_client_connection() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
}

#[test]
fn test_select_graph_and_simple_query() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    let mut graph = client.select_graph("test_integration");

    // Create a simple node
    let result = graph
        .query("CREATE (n:TestNode {name: 'test'}) RETURN n")
        .execute();

    assert!(result.is_ok(), "Failed to execute query");

    // Clean up
    let _ = graph.delete();
}

#[test]
fn test_graph_creation_and_deletion() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    let mut graph = client.select_graph("test_temp_graph");

    // Create some data
    graph
        .query("CREATE (n:Person {name: 'Alice', age: 30})")
        .execute()
        .expect("setup query");

    // Query the data
    let result = graph.query("MATCH (n:Person) RETURN n").execute();

    assert!(result.is_ok());

    // Delete the graph
    let delete_result = graph.delete();
    assert!(delete_result.is_ok(), "Failed to delete graph");
}

#[test]
fn test_multiple_connections() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .with_num_connections(std::num::NonZeroU8::new(4).unwrap())
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    assert_eq!(client.connection_pool_size(), 4);

    let mut graph = client.select_graph("test_multi_conn");
    graph
        .query("CREATE (n:Test {id: 1})")
        .execute()
        .expect("setup query");
    let _ = graph.delete();
}

#[test]
fn test_read_only_query() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    let mut graph = client.select_graph("test_readonly");

    // Create some data first
    graph
        .query("CREATE (n:Data {value: 42})")
        .execute()
        .expect("setup query");

    // Perform read-only query
    let result = graph.ro_query("MATCH (n:Data) RETURN n.value").execute();

    assert!(result.is_ok());

    // Clean up
    let _ = graph.delete();
}

#[test]
fn test_replica_reads_available_single_node() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    // The default read preference keeps reads on the primary.
    assert_eq!(client.read_preference(), ReadPreference::Primary);

    // The test endpoint can be pointed at a Sentinel deployment via env vars, in
    // which case `replica_reads_available()` may legitimately be true. Only assert the
    // single-node expectation (no replica connections) when the endpoint is known to be
    // non-Sentinel; set FALKORDB_SENTINEL to skip that strict assertion.
    if !endpoint_is_sentinel() {
        assert!(!client.replica_reads_available());
    }

    let mut graph = client.select_graph("test_replica_reads_available_single_node");
    graph
        .query("CREATE (n:Data {value: 7})")
        .execute()
        .expect("setup query");

    // Read-only queries must succeed regardless of whether reads are routed to a
    // replica (Sentinel) or served by the primary (single-node). Opting into a replica
    // transparently falls back to the primary when no replica exists.
    assert!(graph
        .ro_query("MATCH (n:Data) RETURN n.value")
        .execute()
        .is_ok());
    assert!(graph
        .ro_query("MATCH (n:Data) RETURN n.value")
        .prefer_replica()
        .execute()
        .is_ok());

    let _ = graph.delete();
}

#[test]
fn test_read_preference_replica_on_write_query_errors() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    let mut graph = client.select_graph("test_read_preference_write_errors");

    // A replica preference on a writable query is rejected before any round-trip — a write can
    // never be routed to a replica.
    assert!(matches!(
        graph
            .query("CREATE (n:Data {value: 1})")
            .prefer_replica()
            .execute(),
        Err(FalkorDBError::ReadPreferenceNotReadOnly { context: "query" })
    ));

    // The same query without the replica preference still works.
    assert!(graph.query("CREATE (n:Data {value: 1})").execute().is_ok());

    let _ = graph.delete();
}

#[test]
fn test_read_preference_replica_on_write_batch_errors() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    let mut graph = client.select_graph("test_read_preference_batch_errors");

    // A batch that mixes a write with a replica preference is rejected: the whole pipeline runs on
    // one connection, and a write cannot run on a replica.
    let mut batch = graph.batch().prefer_replica();
    batch.query("CREATE (n:Data {value: 1})");
    batch.ro_query("MATCH (n:Data) RETURN count(n)");
    assert!(matches!(
        batch.execute(),
        Err(FalkorDBError::ReadPreferenceNotReadOnly { context: "batch" })
    ));

    // An all-read batch may opt into a replica (and falls back to the primary on single-node).
    let mut read_batch = graph.batch().prefer_replica();
    read_batch.ro_query("MATCH (n:Data) RETURN count(n)");
    assert!(read_batch.execute().is_ok());

    // `primary_only()` forces the batch onto the primary, overriding any client default.
    let mut primary_batch = graph.batch().primary_only();
    primary_batch.ro_query("MATCH (n:Data) RETURN count(n)");
    assert!(primary_batch.execute().is_ok());

    let _ = graph.delete();
}

#[test]
fn test_client_default_read_preference_prefer_replica() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .with_read_preference(ReadPreference::PreferReplica)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    assert_eq!(client.read_preference(), ReadPreference::PreferReplica);

    let mut graph = client.select_graph("test_client_default_prefer_replica");
    graph
        .query("CREATE (n:Data {value: 9})")
        .execute()
        .expect("setup query");

    // With a client-wide PreferReplica default, a read-only query is served from a replica when
    // available and otherwise transparently from the primary — either way it succeeds.
    assert!(graph
        .ro_query("MATCH (n:Data) RETURN n.value")
        .execute()
        .is_ok());

    // A read-your-writes path can still force the primary for this client.
    assert!(graph
        .ro_query("MATCH (n:Data) RETURN n.value")
        .primary_only()
        .execute()
        .is_ok());

    // Writes are unaffected by the client read preference (they always use the primary).
    assert!(graph.query("CREATE (n:Data {value: 10})").execute().is_ok());

    let _ = graph.delete();
}

#[test]
fn test_list_graphs() {
    if skip_if_no_server() {
        return;
    }

    let conn_info = get_test_connection_info().expect("valid connection info");

    let client = FalkorClientBuilder::new()
        .with_connection_info(conn_info)
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

    // Create a test graph
    let mut graph = client.select_graph("test_list_graphs");
    graph
        .query("CREATE (n:Node)")
        .execute()
        .expect("setup query");

    // Should include our test graph
    let graphs = client.list_graphs().expect("list graphs");
    assert!(
        graphs.iter().any(|name| name == "test_list_graphs"),
        "test_list_graphs missing from {graphs:?}"
    );

    // Clean up
    let _ = graph.delete();
}

mod typed_params {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{FalkorClientBuilder, FalkorValue};
    use std::collections::BTreeMap;

    fn graph_for(name: &str) -> Option<falkordb::SyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete();
        Some(graph)
    }

    #[test]
    fn test_with_param_scalars_round_trip() {
        let Some(mut graph) = graph_for("test_params_scalars") else {
            return;
        };
        let mut result = graph
            .query("RETURN $s, $i, $f, $b, $n")
            .with_param("s", "it's a \"test\"")
            .with_param("i", 42i64)
            .with_param("f", 2.5f64)
            .with_param("b", true)
            .with_param("n", Option::<i64>::None)
            .execute()
            .expect("query should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");
        assert_eq!(
            row.into_values(),
            vec![
                FalkorValue::String("it's a \"test\"".to_string()),
                FalkorValue::I64(42),
                FalkorValue::F64(2.5),
                FalkorValue::Bool(true),
                FalkorValue::None,
            ]
        );
        let _ = graph.delete();
    }

    #[test]
    fn test_with_param_injection_is_inert() {
        let Some(mut graph) = graph_for("test_params_injection") else {
            return;
        };
        let payload = "'; MATCH (n) DETACH DELETE n //";
        graph
            .query("CREATE (:Tag {name: $name})")
            .with_param("name", payload)
            .execute()
            .expect("create should succeed");

        // The payload must be stored verbatim, and nothing should have been deleted/executed.
        let mut result = graph
            .query("MATCH (t:Tag) RETURN t.name")
            .execute()
            .expect("read should succeed");
        let row = result
            .data
            .next()
            .expect("the node must still exist")
            .expect("row should parse");
        assert_eq!(
            row.into_iter().next(),
            Some(FalkorValue::String(payload.to_string()))
        );
        let _ = graph.delete();
    }

    #[test]
    fn test_with_param_list_in_clause() {
        let Some(mut graph) = graph_for("test_params_list") else {
            return;
        };
        graph
            .query("UNWIND [1, 2, 3, 4] AS v CREATE (:N {v: v})")
            .execute()
            .expect("create should succeed");
        let mut result = graph
            .query("MATCH (n:N) WHERE n.v IN $vals RETURN count(n)")
            .with_param("vals", [2, 4])
            .execute()
            .expect("query should succeed");
        let count = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse")
            .try_get_at::<i64>(0)
            .expect("column 0 should be an i64");
        assert_eq!(count, 2);
        let _ = graph.delete();
    }

    #[test]
    fn test_with_param_map_and_point_workaround() {
        let Some(mut graph) = graph_for("test_params_point") else {
            return;
        };
        let coords = BTreeMap::from([("latitude", 32.07), ("longitude", 34.79)]);
        let mut result = graph
            .query("RETURN point($p)")
            .with_param("p", coords)
            .execute()
            .expect("point($p) workaround should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");
        let value = row.into_iter().next().expect("expected a point");
        assert!(matches!(value, FalkorValue::Point(_)));
        let _ = graph.delete();
    }

    #[test]
    fn test_invalid_param_name_errors_before_network() {
        let Some(mut graph) = graph_for("test_params_bad_name") else {
            return;
        };
        let result = graph
            .query("RETURN $x")
            .with_param("bad name", 1i64)
            .execute();
        assert!(
            matches!(result, Err(falkordb::FalkorDBError::ParamEncoding { .. })),
            "an invalid parameter name must fail with ParamEncoding"
        );
        let _ = graph.delete();
    }

    #[test]
    fn test_with_params_collection() {
        let Some(mut graph) = graph_for("test_params_collection") else {
            return;
        };
        let mut result = graph
            .query("RETURN $a + $b")
            .with_params([("a", 10i64), ("b", 32i64)])
            .execute()
            .expect("query should succeed");
        let value = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse")
            .try_get_at::<i64>(0)
            .expect("column 0 should be an i64");
        assert_eq!(value, 42);
        let _ = graph.delete();
    }

    #[test]
    fn test_with_raw_param() {
        let Some(mut graph) = graph_for("test_params_raw") else {
            return;
        };
        let mut result = graph
            .query("RETURN $v")
            .with_raw_param("v", "[1, 2, 3]")
            .execute()
            .expect("query should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");
        assert_eq!(
            row.into_iter().next(),
            Some(FalkorValue::Array(vec![
                FalkorValue::I64(1),
                FalkorValue::I64(2),
                FalkorValue::I64(3),
            ]))
        );
        let _ = graph.delete();
    }

    #[test]
    fn test_try_with_param() {
        let Some(mut graph) = graph_for("test_params_try") else {
            return;
        };
        // A non-finite float fails eagerly, before building the query.
        assert!(graph
            .query("RETURN $x")
            .try_with_param("x", f64::NAN)
            .is_err());

        // A valid value succeeds and executes.
        let mut result = graph
            .query("RETURN $x")
            .try_with_param("x", 7i64)
            .expect("valid param should be accepted")
            .execute()
            .expect("query should succeed");
        let value = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse")
            .try_get_at::<i64>(0)
            .expect("column 0 should be an i64");
        assert_eq!(value, 7);
        let _ = graph.delete();
    }

    #[test]
    fn test_with_param_last_wins_and_clears_error() {
        let Some(mut graph) = graph_for("test_params_lastwins") else {
            return;
        };
        // The last value for a key wins, and a later valid value clears an earlier encoding
        // error for the same key.
        let mut result = graph
            .query("RETURN $x")
            .with_param("x", f64::NAN) // would error
            .with_param("x", 7i64) // overrides → valid
            .execute()
            .expect("the override should clear the earlier error");
        let value = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse")
            .try_get_at::<i64>(0)
            .expect("column 0 should be an i64");
        assert_eq!(value, 7);
        let _ = graph.delete();
    }

    #[test]
    fn test_with_params_invalid_value_fails_at_execute() {
        let Some(mut graph) = graph_for("test_params_invalid_collection") else {
            return;
        };
        let result = graph
            .query("RETURN $x")
            .with_params([("x", f64::NAN)])
            .execute();
        assert!(matches!(
            result,
            Err(falkordb::FalkorDBError::ParamEncoding { .. })
        ));
        let _ = graph.delete();
    }
}

mod header_aware_rows {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{FalkorClientBuilder, FalkorDBError, FalkorResult, FalkorValue, Row};

    fn graph_for(name: &str) -> Option<falkordb::SyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete();
        Some(graph)
    }

    #[test]
    fn test_row_by_alias_and_index() {
        let Some(mut graph) = graph_for("test_rows_by_alias") else {
            return;
        };
        let mut result = graph
            .query("RETURN 'Trinity' AS name, 37 AS age")
            .execute()
            .expect("query should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");

        // Header is preserved and shared.
        assert_eq!(row.columns(), ["name", "age"]);

        // By alias, typed.
        assert_eq!(row.try_get::<String>("name").unwrap(), "Trinity");
        assert_eq!(row.try_get::<i64>("age").unwrap(), 37);

        // By index, typed and borrowing.
        assert_eq!(row.try_get_at::<i64>(1).unwrap(), 37);
        assert_eq!(
            row.get_at(0),
            Some(&FalkorValue::String("Trinity".to_string()))
        );

        // A wrong type is a TypeError, not a silent coercion.
        assert!(matches!(
            row.try_get::<i64>("name"),
            Err(FalkorDBError::TypeError { .. })
        ));
        let _ = graph.delete();
    }

    #[test]
    fn test_row_missing_column_errors() {
        let Some(mut graph) = graph_for("test_rows_missing_column") else {
            return;
        };
        let mut result = graph
            .query("RETURN 1 AS x")
            .execute()
            .expect("query should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");

        match row.try_get::<i64>("does_not_exist") {
            Err(FalkorDBError::MissingColumn { name }) => assert_eq!(name, "does_not_exist"),
            other => panic!("expected MissingColumn, got {other:?}"),
        }
        let _ = graph.delete();
    }

    #[test]
    fn test_collect_rows_short_circuits_into_result() {
        let Some(mut graph) = graph_for("test_rows_collect") else {
            return;
        };
        let result = graph
            .query("UNWIND range(1, 5) AS i RETURN i AS n ORDER BY i")
            .execute()
            .expect("query should succeed");

        // The whole set collects into a single `FalkorResult<Vec<Row>>` (short-circuiting on Err).
        let rows: Vec<Row> = result
            .data
            .collect::<FalkorResult<Vec<Row>>>()
            .expect("all rows should parse");
        let values: Vec<i64> = rows
            .iter()
            .map(|row| row.try_get_at::<i64>(0).unwrap())
            .collect();
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
        let _ = graph.delete();
    }
}

#[cfg(feature = "tokio")]
mod async_tests {
    use super::*;
    use futures::TryStreamExt;

    #[tokio::test]
    async fn test_async_client_connection() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        falkordb::FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
    }

    #[tokio::test]
    async fn test_async_query() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = falkordb::FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_async_query");

        let result = graph
            .query("CREATE (n:AsyncTest {value: 123}) RETURN n")
            .execute()
            .await;

        assert!(result.is_ok());

        let _ = graph.delete().await;
    }

    // Regression test for the redis-rs 1.x 500ms default response-timeout bug: the default async
    // client must impose no client-side deadline (the pre-bug behavior), while an explicit short
    // timeout must still cut a query off.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_default_response_timeout_imposes_no_client_deadline() {
        if skip_if_no_server() {
            return;
        }

        // A light query that still takes tens of milliseconds server-side — long enough to blow
        // past the 1ms client-side deadline asserted below, yet cheap enough not to strain CI (a
        // heavier query flakes under parallel test load). The contrast (default completes, the
        // deadline cuts) is what matters, so the exact duration only needs to exceed 1ms.
        const QUERY: &str = "UNWIND range(1, 500000) AS x WITH x WHERE x % 2 = 0 RETURN count(x)";

        // Default async client: no client-side response timeout — the pre-redis-1.x behavior the
        // fix restores. The query runs to completion instead of being cut off.
        let conn_info = get_test_connection_info().expect("valid test connection info");
        let default_client = falkordb::FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("the default async client should build against the test server");
        let mut graph = default_client.select_graph("test_default_response_timeout");
        let default_result = graph.query(QUERY).execute().await;
        let _ = graph.delete().await;
        assert!(
            default_result.is_ok(),
            "the default client applies no client-side response timeout, so the query must \
             complete just as it did before redis-rs 1.x introduced its 500ms default"
        );

        // Contrast: a short explicit response timeout cuts the very same query, proving the
        // deadline is genuinely applied to async connections (what redis-rs 1.x's 500ms default
        // silently did) and that the default above truly means "no deadline".
        let conn_info = get_test_connection_info().expect("valid test connection info");
        let bounded_client = falkordb::FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .with_response_timeout(Some(std::time::Duration::from_millis(1)))
            .build()
            .await
            .expect("the bounded async client should build against the test server");
        let mut graph = bounded_client.select_graph("test_bounded_response_timeout");
        let bounded_result = graph.query(QUERY).execute().await;
        let _ = graph.delete().await;
        assert!(
            bounded_result.is_err(),
            "a 1ms client-side response timeout must cut off the query"
        );
    }

    #[cfg(feature = "serde")]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_async_query_as() {
        use serde::Deserialize;

        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = falkordb::FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        #[derive(Debug, Deserialize, PartialEq)]
        struct Movie {
            title: String,
            year: i64,
        }

        let mut graph = client.select_graph("test_async_query_as");
        let _ = graph.delete().await;

        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995})")
            .execute()
            .await
            .expect("create should succeed");

        let movies: Vec<Movie> = graph
            .query("MATCH (m:Movie) RETURN m")
            .query_as::<Movie>()
            .execute()
            .await
            .expect("query should succeed")
            .data
            .try_collect()
            .await
            .expect("row mapping should succeed");

        assert_eq!(
            movies,
            vec![Movie {
                title: "Heat".to_string(),
                year: 1995,
            }]
        );

        let _ = graph.delete().await;
    }
}

#[cfg(feature = "serde")]
mod serde_typed_mapping {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::FalkorClientBuilder;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Movie {
        title: String,
        year: i64,
        #[serde(default)]
        rating: Option<f64>,
    }

    #[test]
    fn test_deserialize_node_into_struct() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_serde_typed_mapping");
        let _ = graph.delete();

        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995, rating: 8.3})")
            .execute()
            .expect("create should succeed");

        let mut result = graph
            .query("MATCH (m:Movie) RETURN m")
            .execute()
            .expect("query should succeed");

        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");
        let node = row.into_iter().next().expect("expected a node column");
        let movie: Movie = node.deserialize_into().expect("deserialize should succeed");

        assert_eq!(
            movie,
            Movie {
                title: "Heat".to_string(),
                year: 1995,
                rating: Some(8.3),
            }
        );

        let _ = graph.delete();
    }

    #[test]
    fn test_deserialize_scalar_column() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_serde_scalar_column");
        let _ = graph.delete();

        let mut result = graph
            .query("RETURN 42")
            .execute()
            .expect("query should succeed");

        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");
        let value = row.into_iter().next().expect("expected a column");
        let number: i64 = value
            .deserialize_into()
            .expect("deserialize should succeed");
        assert_eq!(number, 42);

        let _ = graph.delete();
    }

    #[test]
    fn test_query_as_node_rows() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_serde_query_as_nodes");
        let _ = graph.delete();

        graph
            .query(
                "CREATE (:Movie {title: 'Heat', year: 1995, rating: 8.3}), \
                 (:Movie {title: 'Casino', year: 1995})",
            )
            .execute()
            .expect("create should succeed");

        let mut movies: Vec<Movie> = graph
            .query("MATCH (m:Movie) RETURN m")
            .query_as::<Movie>()
            .execute()
            .expect("query should succeed")
            .data
            .collect::<Result<_, _>>()
            .expect("row mapping should succeed");

        movies.sort_by(|a, b| a.title.cmp(&b.title));
        assert_eq!(
            movies,
            vec![
                Movie {
                    title: "Casino".to_string(),
                    year: 1995,
                    rating: None,
                },
                Movie {
                    title: "Heat".to_string(),
                    year: 1995,
                    rating: Some(8.3),
                },
            ]
        );

        let _ = graph.delete();
    }

    #[test]
    fn test_query_as_multi_column_aliased() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_serde_query_as_aliased");
        let _ = graph.delete();

        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995})")
            .execute()
            .expect("create should succeed");

        let rows: Vec<Movie> = graph
            .query("MATCH (m:Movie) RETURN m.title AS title, m.year AS year")
            .query_as::<Movie>()
            .execute()
            .expect("query should succeed")
            .data
            .collect::<Result<_, _>>()
            .expect("row mapping should succeed");

        assert_eq!(
            rows,
            vec![Movie {
                title: "Heat".to_string(),
                year: 1995,
                rating: None,
            }]
        );

        let _ = graph.delete();
    }

    #[test]
    fn test_query_as_scalar_rows() {
        if skip_if_no_server() {
            return;
        }

        let conn_info = get_test_connection_info().expect("valid connection info");

        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");

        let mut graph = client.select_graph("test_serde_query_as_scalar");
        let _ = graph.delete();

        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995})")
            .execute()
            .expect("create should succeed");

        let counts: Vec<i64> = graph
            .query("MATCH (m:Movie) RETURN count(m)")
            .query_as::<i64>()
            .execute()
            .expect("query should succeed")
            .data
            .collect::<Result<_, _>>()
            .expect("row mapping should succeed");

        assert_eq!(counts, vec![1]);

        let _ = graph.delete();
    }
}

#[cfg(feature = "tokio")]
mod async_streaming {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{AsyncGraph, FalkorClientBuilder, FalkorDBError, Row};
    use futures::{StreamExt, TryStreamExt};

    async fn async_graph_for(name: &str) -> Option<AsyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete().await;
        Some(graph)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_try_collect_typed_values() {
        let Some(mut graph) = async_graph_for("test_async_stream_collect").await else {
            return;
        };
        graph
            .query("UNWIND range(1, 5) AS i CREATE (:N {v: i})")
            .execute()
            .await
            .expect("create");

        let result = graph
            .query("MATCH (n:N) RETURN n.v AS v ORDER BY v")
            .execute()
            .await
            .expect("query");
        // The RowStream composes with StreamExt::map + TryStreamExt::try_collect.
        let values: Vec<i64> = result
            .data
            .map(|row| row?.try_get::<i64>("v"))
            .try_collect()
            .await
            .expect("collect");
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
        let _ = graph.delete().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn row_stream_moves_into_spawned_task() {
        let Some(mut graph) = async_graph_for("test_async_stream_spawn").await else {
            return;
        };
        graph
            .query("UNWIND range(1, 10) AS i CREATE (:N {v: i})")
            .execute()
            .await
            .expect("create");

        let result = graph
            .query("MATCH (n:N) RETURN n.v AS v")
            .execute()
            .await
            .expect("query");
        // `RowStream` is Send + 'static: move it into a task while the graph stays usable.
        let count: i64 = tokio::spawn(async move {
            result
                .data
                .try_fold(
                    0i64,
                    |acc, _row| async move { Ok::<_, FalkorDBError>(acc + 1) },
                )
                .await
        })
        .await
        .expect("join")
        .expect("fold");
        assert_eq!(count, 10);
        // graph is still usable after moving the result into the task
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fan_out_with_buffer_unordered_over_cloned_handle() {
        let Some(mut graph) = async_graph_for("test_async_stream_fanout").await else {
            return;
        };
        graph
            .query("UNWIND range(1, 5) AS i CREATE (:N {v: i})")
            .execute()
            .await
            .expect("create");

        let result = graph
            .query("MATCH (n:N) RETURN n.v AS v")
            .execute()
            .await
            .expect("query");
        // For each row run a follow-up query on a *cloned* handle, with bounded concurrency.
        let mut doubled: Vec<i64> = result
            .data
            .map(|row| {
                let g = graph.clone();
                async move {
                    let mut g = g;
                    let v: i64 = row?.try_get("v")?;
                    let mut r = g.query(format!("RETURN {v} * 2")).execute().await?;
                    let doubled: i64 = r.data.try_next().await?.expect("a row").try_get_at(0)?;
                    Ok::<i64, FalkorDBError>(doubled)
                }
            })
            .buffer_unordered(4)
            .try_collect()
            .await
            .expect("fan-out");
        doubled.sort_unstable();
        assert_eq!(doubled, vec![2, 4, 6, 8, 10]);
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_nodes_refreshes_schema_inline() {
        let Some(mut graph) = async_graph_for("test_async_stream_nodes").await else {
            return;
        };
        graph
            .query(
                "CREATE (:Movie {title: 'Heat', year: 1995}), (:Movie {title: 'Dune', year: 2021})",
            )
            .execute()
            .await
            .expect("create");

        // Returning whole nodes forces compact-id parsing + a schema refresh during streaming.
        let result = graph
            .query("MATCH (m:Movie) RETURN m")
            .execute()
            .await
            .expect("query");
        let rows: Vec<Row> = result.data.try_collect().await.expect("stream nodes");
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert!(row.get_at(0).and_then(|v| v.as_node()).is_some());
        }
        graph.delete().await.expect("delete");
    }

    #[cfg(feature = "serde")]
    #[tokio::test(flavor = "multi_thread")]
    async fn typed_stream_query_as() {
        #[derive(serde::Deserialize, PartialEq, Debug)]
        struct Movie {
            title: String,
            year: i64,
        }
        let Some(mut graph) = async_graph_for("test_async_typed_stream").await else {
            return;
        };
        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995})")
            .execute()
            .await
            .expect("create");

        let result = graph
            .query("MATCH (m:Movie) RETURN m")
            .query_as::<Movie>()
            .execute()
            .await
            .expect("query_as");
        let movies: Vec<Movie> = result.data.try_collect().await.expect("collect");
        assert_eq!(
            movies,
            vec![Movie {
                title: "Heat".to_string(),
                year: 1995
            }]
        );
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_streams_from_clones_share_schema() {
        let Some(mut graph) = async_graph_for("test_async_stream_concurrent").await else {
            return;
        };
        graph
            .query("UNWIND range(1, 40) AS i CREATE (:Movie {year: i})")
            .execute()
            .await
            .expect("create");

        // Two cloned handles stream node results concurrently, sharing one schema cache (RwLock).
        let g1 = graph.clone();
        let g2 = graph.clone();
        let t1 = tokio::spawn(async move {
            let mut g = g1;
            g.query("MATCH (m:Movie) RETURN m")
                .execute()
                .await?
                .data
                .try_collect::<Vec<Row>>()
                .await
        });
        let t2 = tokio::spawn(async move {
            let mut g = g2;
            g.query("MATCH (m:Movie) RETURN m")
                .execute()
                .await?
                .data
                .try_collect::<Vec<Row>>()
                .await
        });
        let (r1, r2) = tokio::join!(t1, t2);
        assert_eq!(r1.expect("join1").expect("collect1").len(), 40);
        assert_eq!(r2.expect("join2").expect("collect2").len(), 40);
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stream_is_parsed_eagerly_and_survives_graph_deletion() {
        let Some(mut graph) = async_graph_for("test_async_stream_eager").await else {
            return;
        };
        graph
            .query("CREATE (:Movie {title: 'Heat', year: 1995})")
            .execute()
            .await
            .expect("create");

        // Take the result but do not consume the stream yet. Rows carry compact label/property ids
        // that need the schema to decode.
        let result = graph
            .query("MATCH (m:Movie) RETURN m")
            .execute()
            .await
            .expect("query");

        // Delete the graph (which clears the shared schema cache) before draining the stream.
        graph.delete().await.expect("delete");

        // Because rows are parsed eagerly at execute() time, the node still decodes correctly
        // against the query-time schema rather than failing or misparsing against the now-empty one.
        let rows: Vec<Row> = result
            .data
            .try_collect()
            .await
            .expect("collect after delete");
        assert_eq!(rows.len(), 1);
        let node: falkordb::Node = rows[0].try_get_at(0).expect("node");
        assert_eq!(node.labels, vec!["Movie".to_string()]);
        assert_eq!(
            node.properties
                .get("title")
                .and_then(|v| v.as_string())
                .map(String::as_str),
            Some("Heat")
        );
    }
}

mod batch_pipelining {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{BatchQuery, FalkorClientBuilder, FalkorDBError};

    fn graph_for(name: &str) -> Option<falkordb::SyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete();
        Some(graph)
    }

    #[test]
    fn bulk_create_then_count_in_one_round_trip() {
        let Some(mut graph) = graph_for("test_batch_bulk") else {
            return;
        };
        let mut batch = graph.batch();
        for i in 1..=5 {
            batch.query("CREATE (:N {v: $v})").with_param("v", i);
        }
        batch.ro_query("MATCH (n:N) RETURN count(n) AS n");
        let results = batch.execute().expect("batch dispatched");

        assert_eq!(results.len(), 6);
        for r in &results[..5] {
            assert!(r.is_ok(), "create failed: {r:?}");
        }
        let count: i64 = results[5].as_ref().expect("count ok").data[0]
            .try_get("n")
            .expect("n");
        assert_eq!(count, 5);
        graph.delete().expect("delete");
    }

    #[test]
    fn invalid_query_is_isolated_and_siblings_commit() {
        let Some(mut graph) = graph_for("test_batch_isolated") else {
            return;
        };
        let mut batch = graph.batch();
        batch.query("CREATE (:N {v: 1})");
        batch.query("THIS IS NOT CYPHER"); // invalid -> per-item Err
        batch.query("CREATE (:N {v: 2})");
        let results = batch.execute().expect("batch dispatched");

        assert!(results[0].is_ok());
        assert!(
            matches!(results[1], Err(FalkorDBError::RedisError(_))),
            "bad cypher must surface as that item's Err, got {:?}",
            results[1]
        );
        assert!(results[2].is_ok());

        // Both valid siblings committed despite the middle failure.
        let mut count = graph
            .ro_query("MATCH (n:N) RETURN count(n) AS n")
            .execute()
            .expect("count");
        let n: i64 = count.data.next().unwrap().unwrap().try_get("n").unwrap();
        assert_eq!(n, 2);
        graph.delete().expect("delete");
    }

    #[test]
    fn param_encode_error_is_isolated() {
        let Some(mut graph) = graph_for("test_batch_param_err") else {
            return;
        };
        let mut batch = graph.batch();
        batch.query("CREATE (:N {v: 1})");
        batch
            .query("CREATE (:N {v: $v})")
            .with_param("invalid name!", 1); // never encodes -> never sent
        batch.query("CREATE (:N {v: 2})");
        let results = batch.execute().expect("batch dispatched");

        assert!(results[0].is_ok());
        assert!(results[1].is_err(), "param encode error -> per-item Err");
        assert!(results[2].is_ok());
        graph.delete().expect("delete");
    }

    #[test]
    fn empty_batch_returns_empty() {
        let Some(mut graph) = graph_for("test_batch_empty") else {
            return;
        };
        let results = graph.batch().execute().expect("empty batch ok");
        assert!(results.is_empty());
    }

    #[test]
    fn readonly_only_batch_uses_readonly_path() {
        let Some(mut graph) = graph_for("test_batch_ro_only") else {
            return;
        };
        // Seed with a separate write, then run a batch of only read-only queries so
        // execute() takes the read-only connection path (no writes in the batch).
        graph
            .query("CREATE (:N {v: 1}), (:N {v: 2})")
            .execute()
            .expect("seed");
        let mut batch = graph.batch();
        batch.ro_query("MATCH (n:N) RETURN count(n) AS n");
        batch.ro_query("MATCH (n:N) RETURN max(n.v) AS m");
        let results = batch.execute().expect("ro batch dispatched");

        assert_eq!(results.len(), 2);
        let n: i64 = results[0].as_ref().expect("count ok").data[0]
            .try_get("n")
            .expect("n");
        assert_eq!(n, 2);
        let m: i64 = results[1].as_ref().expect("max ok").data[0]
            .try_get("m")
            .expect("m");
        assert_eq!(m, 2);
        graph.delete().expect("delete");
    }

    #[test]
    fn query_with_timeout_executes() {
        let Some(mut graph) = graph_for("test_query_timeout") else {
            return;
        };
        let mut result = graph
            .query("RETURN 1 AS one")
            .with_timeout(5000)
            .execute()
            .expect("query with timeout");
        let v: i64 = result.data.next().unwrap().unwrap().try_get("one").unwrap();
        assert_eq!(v, 1);
        graph.delete().expect("delete");
    }

    #[test]
    fn write_then_read_new_label_in_same_batch() {
        let Some(mut graph) = graph_for("test_batch_newlabel") else {
            return;
        };
        let mut batch = graph.batch();
        batch.query("CREATE (:Movie {title: 'Heat'})");
        batch.ro_query("MATCH (m:Movie) RETURN m.title AS title");
        let results = batch.execute().expect("batch dispatched");

        assert!(results[0].is_ok());
        let rows = &results[1].as_ref().expect("read ok").data;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].try_get::<String>("title").unwrap(), "Heat");
        graph.delete().expect("delete");
    }

    #[test]
    fn push_owned_batch_queries() {
        let Some(mut graph) = graph_for("test_batch_push") else {
            return;
        };
        let mut read = BatchQuery::read("MATCH (n:N) RETURN count(n) AS n");
        read.with_timeout(5000);

        let mut batch = graph.batch();
        batch.push(BatchQuery::write("CREATE (:N {v: 1})"));
        batch.push(read);
        let results = batch.execute().expect("batch dispatched");

        assert!(results[0].is_ok());
        let n: i64 = results[1].as_ref().unwrap().data[0].try_get("n").unwrap();
        assert_eq!(n, 1);
        graph.delete().expect("delete");
    }
}

#[cfg(feature = "tokio")]
mod async_batch_pipelining {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{AsyncGraph, ConnectionStrategy, FalkorClientBuilder, FalkorDBError};
    use std::num::NonZeroU8;

    async fn async_graph_for(name: &str) -> Option<AsyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .build()
            .await
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete().await;
        Some(graph)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_bulk_create_then_count() {
        let Some(mut graph) = async_graph_for("test_async_batch_bulk").await else {
            return;
        };
        let mut batch = graph.batch();
        for i in 1..=5 {
            batch.query("CREATE (:N {v: $v})").with_param("v", i);
        }
        batch.ro_query("MATCH (n:N) RETURN count(n) AS n");
        let results = batch.execute().await.expect("batch dispatched");

        assert_eq!(results.len(), 6);
        for r in &results[..5] {
            assert!(r.is_ok());
        }
        let count: i64 = results[5].as_ref().expect("count ok").data[0]
            .try_get("n")
            .expect("n");
        assert_eq!(count, 5);
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_invalid_query_is_isolated() {
        let Some(mut graph) = async_graph_for("test_async_batch_isolated").await else {
            return;
        };
        let mut batch = graph.batch();
        batch.query("CREATE (:N {v: 1})");
        batch.query("NOT CYPHER AT ALL");
        batch.query("CREATE (:N {v: 2})");
        let results = batch.execute().await.expect("batch dispatched");

        assert!(results[0].is_ok());
        assert!(matches!(results[1], Err(FalkorDBError::RedisError(_))));
        assert!(results[2].is_ok());
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_empty_batch_returns_empty() {
        let Some(mut graph) = async_graph_for("test_async_batch_empty").await else {
            return;
        };
        let results = graph.batch().execute().await.expect("empty async batch ok");
        assert!(results.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_readonly_only_batch_uses_readonly_path() {
        let Some(mut graph) = async_graph_for("test_async_batch_ro_only").await else {
            return;
        };
        graph
            .query("CREATE (:N {v: 1}), (:N {v: 2})")
            .execute()
            .await
            .expect("seed");
        let mut batch = graph.batch();
        batch.ro_query("MATCH (n:N) RETURN count(n) AS n");
        batch.ro_query("MATCH (n:N) RETURN max(n.v) AS m");
        let results = batch.execute().await.expect("ro async batch");

        assert_eq!(results.len(), 2);
        let n: i64 = results[0].as_ref().expect("count ok").data[0]
            .try_get("n")
            .expect("n");
        assert_eq!(n, 2);
        let m: i64 = results[1].as_ref().expect("max ok").data[0]
            .try_get("m")
            .expect("m");
        assert_eq!(m, 2);
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_query_with_timeout_executes() {
        use futures::TryStreamExt;
        let Some(mut graph) = async_graph_for("test_async_query_timeout").await else {
            return;
        };
        let result = graph
            .query("RETURN 1 AS one")
            .with_timeout(5000)
            .execute()
            .await
            .expect("async query with timeout");
        let rows: Vec<falkordb::Row> = result.data.try_collect().await.expect("collect");
        let v: i64 = rows[0].try_get("one").unwrap();
        assert_eq!(v, 1);
        graph.delete().await.expect("delete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn async_batch_over_pooled_connection() {
        // The pooled async strategy uses the non-multiplexed connection variant, so this exercises
        // the pipeline dispatch path for that variant.
        if skip_if_no_server() {
            return;
        }
        let conn_info = get_test_connection_info().expect("conn info");
        let client = FalkorClientBuilder::new_async()
            .with_connection_info(conn_info)
            .with_connection_strategy(ConnectionStrategy::Pooled {
                size: NonZeroU8::new(2).expect("valid pool size"),
            })
            .build()
            .await
            .expect("pooled client");
        let mut graph = client.select_graph("test_async_batch_pooled");
        let _ = graph.delete().await;

        let mut batch = graph.batch();
        batch.query("CREATE (:N {v: 1})");
        batch.ro_query("MATCH (n:N) RETURN count(n) AS n");
        let results = batch.execute().await.expect("batch dispatched");

        assert!(results[0].is_ok());
        let n: i64 = results[1].as_ref().unwrap().data[0].try_get("n").unwrap();
        assert_eq!(n, 1);
        graph.delete().await.expect("delete");
    }
}

mod temporal_values {
    use super::{get_test_connection_info, skip_if_no_server};
    use falkordb::{Date, DateTime, Duration, FalkorClientBuilder, Time};

    fn graph_for(name: &str) -> Option<falkordb::SyncGraph> {
        if skip_if_no_server() {
            return None;
        }
        let conn_info = get_test_connection_info().expect("valid connection info");
        let client = FalkorClientBuilder::new()
            .with_connection_info(conn_info)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(name);
        let _ = graph.delete();
        Some(graph)
    }

    /// End-to-end: FalkorDB temporal scalars (markers 13/14/15/16) decode into the typed
    /// `DateTime` / `Date` / `Time` / `Duration` values rather than surfacing as `Unparseable`.
    #[test]
    fn test_temporal_values_round_trip() {
        let Some(mut graph) = graph_for("test_temporal_round_trip") else {
            return;
        };
        let mut result = graph
            .query(
                "RETURN date('1947-11-29') AS d, localdatetime('1947-11-29T00:00:00') AS dt, \
                 localtime() AS t, duration({days: 3}) AS dur",
            )
            .execute()
            .expect("temporal query should succeed");
        let row = result
            .data
            .next()
            .expect("expected a row")
            .expect("row should parse");

        // `date('1947-11-29')` is seconds since the Unix epoch at UTC midnight (negative, pre-1970).
        let d: Date = row.try_get("d").expect("date column");
        assert_eq!(d.seconds().get(), -697_161_600);

        // `localdatetime('1947-11-29T00:00:00')` is the same instant decoded as a `DateTime` (marker 13).
        let dt: DateTime = row.try_get("dt").expect("datetime column");
        assert_eq!(dt.seconds().get(), -697_161_600);

        // `localtime()` is a `Time`; its exact value is dynamic, so just assert it decoded into the
        // typed value (rather than `Unparseable`). A `localtime`/`time` scalar is non-negative —
        // unlike `date`/`datetime`, which are negative before 1970 (see `d` above).
        let t: Time = row.try_get("t").expect("time column");
        assert!(t.seconds().get() >= 0);

        // `duration({days: 3})` is 3 * 86400 seconds.
        let dur: Duration = row.try_get("dur").expect("duration column");
        assert_eq!(dur.seconds().get(), 259_200);
        assert_eq!(
            dur.as_std_duration(),
            Some(std::time::Duration::from_secs(259_200))
        );

        // The typed instant/span algebra composes as expected: shifting an instant by a duration
        // and back is a no-op.
        let instant = DateTime::new(d.seconds().get());
        assert_eq!(instant + dur - dur, instant);
        assert_eq!((instant - instant), Duration::new(0));

        let _ = graph.delete();
    }
}

#[cfg(feature = "tokio")]
mod async_schema_refresh {
    use super::*;

    /// A client that fetches names on an unknown id, as it does on a server older than FalkorDB
    /// 6.2.0: these tests are about that fetch, which `SCHEMA_HASH` makes unnecessary on newer
    /// servers.
    async fn new_client() -> Option<falkordb::FalkorAsyncClient> {
        if skip_if_no_server() {
            return None;
        }
        Some(
            FalkorClientBuilder::new_async()
                .with_connection_info(get_test_connection_info().expect("valid connection info"))
                .with_schema_hash(false)
                .build()
                .await
                .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)"),
        )
    }

    // Default `#[tokio::test]` is a current-thread runtime, which the schema refresh used to reject.
    #[tokio::test]
    async fn async_query_on_current_thread_runtime() {
        let Some(client) = new_client().await else {
            return;
        };
        let mut graph = client.select_graph("async_schema_current_thread");
        let _ = graph.delete().await;

        let mut result = graph
            .query("CREATE (n:BrandNewLabel {brand_new_key: 1}) RETURN n")
            .execute()
            .await
            .expect("schema refresh must work without a multi-thread runtime");
        use futures::StreamExt;
        let row = result.data.next().await.expect("one row").expect("parsed");
        let falkordb::FalkorValue::Node(node) = &row.into_values()[0] else {
            panic!("expected a node");
        };
        assert_eq!(node.labels, vec!["BrandNewLabel"]);
        assert!(node.properties.contains_key("brand_new_key"));

        let _ = graph.delete().await;
    }

    #[tokio::test]
    async fn async_batch_on_current_thread_runtime() {
        let Some(client) = new_client().await else {
            return;
        };
        let mut graph = client.select_graph("async_schema_batch_current_thread");
        let _ = graph.delete().await;

        let mut batch = graph.batch();
        batch.query("CREATE (n:BatchNewLabel {k: 1}) RETURN n");
        let results = batch.execute().await.expect("batch executes");
        assert_eq!(results.len(), 1);
        assert!(results.into_iter().all(|r| r.is_ok()));

        let _ = graph.delete().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_schema_refresh_does_not_starve_runtime() {
        let Some(client) = new_client().await else {
            return;
        };
        let mut graph = client.select_graph("async_schema_concurrent");
        let _ = graph.delete().await;

        let tasks: Vec<_> = (0..16)
            .map(|i| {
                let mut graph = graph.clone();
                tokio::spawn(async move {
                    use futures::StreamExt;
                    let mut result = graph
                        .query(format!("CREATE (n:ConcLabel{i} {{k{i}: {i}}}) RETURN n"))
                        .execute()
                        .await?;
                    // Row-level schema decoding errors only show up when the stream is consumed.
                    let rows: Vec<_> = result.data.by_ref().collect().await;
                    assert_eq!(rows.len(), 1);
                    rows.into_iter().next().expect("one row").map(|_| ())
                })
            })
            .collect();

        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            for task in tasks {
                task.await.expect("task joined").expect("query succeeded");
            }
        })
        .await
        .expect("all tasks finish before the deadline");

        let _ = graph.delete().await;
    }
}

/// A pooled connection that dies while the server cannot be reached must not be handed to the
/// next command once the server is back.
mod connection_recovery {
    use super::{endpoint_is_sentinel, skip_if_no_server, test_server_address};
    use falkordb::{FalkorClientBuilder, FalkorConnectionInfo, FalkorDBError};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::num::NonZeroU8;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    /// A TCP proxy in front of the test server that can simulate an outage: [`cut`](Self::cut)
    /// severs every proxied connection and turns new ones away until [`restore`](Self::restore).
    struct OutageProxy {
        port: u16,
        up: Arc<AtomicBool>,
        sockets: Arc<Mutex<Vec<TcpStream>>>,
    }

    impl OutageProxy {
        fn start() -> Self {
            let server = test_server_address();
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind the proxy");
            let port = listener
                .local_addr()
                .expect("read the proxy address")
                .port();
            let up = Arc::new(AtomicBool::new(true));
            let sockets = Arc::new(Mutex::new(Vec::new()));
            let (accepting, tracked) = (Arc::clone(&up), Arc::clone(&sockets));
            std::thread::spawn(move || {
                for client in listener.incoming().flatten() {
                    // During an outage the accepted socket is dropped, turning the client away.
                    if !accepting.load(Ordering::SeqCst) {
                        continue;
                    }
                    let Ok(upstream) = TcpStream::connect(&server) else {
                        continue;
                    };
                    tracked
                        .lock()
                        .unwrap()
                        .extend([clone(&client), clone(&upstream)]);
                    pump(clone(&client), clone(&upstream));
                    pump(upstream, client);
                }
            });
            Self { port, up, sockets }
        }

        fn connection_info(&self) -> FalkorConnectionInfo {
            crate::common::connection_info(
                &format!("falkor://127.0.0.1:{}", self.port),
                crate::common::test_protocol(),
            )
        }

        fn cut(&self) {
            self.up.store(false, Ordering::SeqCst);
            for socket in self.sockets.lock().unwrap().drain(..) {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }

        fn restore(&self) {
            self.up.store(true, Ordering::SeqCst);
        }
    }

    fn clone(socket: &TcpStream) -> TcpStream {
        socket.try_clone().expect("clone a proxied socket")
    }

    fn pump(
        mut from: TcpStream,
        mut to: TcpStream,
    ) {
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut from, &mut to);
            let _ = to.shutdown(Shutdown::Both);
        });
    }

    #[test]
    fn pooled_sync_client_recovers_after_transient_outage() {
        // Sentinel hands out node addresses, so data connections would bypass the proxy.
        if skip_if_no_server() || endpoint_is_sentinel() {
            return;
        }
        let proxy = OutageProxy::start();
        let client = FalkorClientBuilder::new()
            .with_connection_info(proxy.connection_info())
            .with_num_connections(NonZeroU8::MIN)
            .build()
            .expect("build a client through the proxy");
        client
            .list_graphs()
            .expect("the proxy forwards to the server");

        proxy.cut();
        assert!(
            matches!(client.list_graphs(), Err(FalkorDBError::NoConnection)),
            "the pooled connection died and the server cannot be reached to replace it"
        );

        proxy.restore();
        for attempt in 1..=3 {
            client
                .list_graphs()
                .unwrap_or_else(|err| panic!("command {attempt} after the outage failed: {err}"));
        }
    }

    #[cfg(feature = "tokio")]
    #[tokio::test(flavor = "multi_thread")]
    async fn pooled_async_client_recovers_after_transient_outage() {
        // Sentinel hands out node addresses, so data connections would bypass the proxy.
        if skip_if_no_server() || endpoint_is_sentinel() {
            return;
        }
        let proxy = OutageProxy::start();
        let client = FalkorClientBuilder::new_async()
            .with_connection_info(proxy.connection_info())
            .with_connection_strategy(falkordb::ConnectionStrategy::Pooled {
                size: NonZeroU8::MIN,
            })
            .build()
            .await
            .expect("build a client through the proxy");
        client
            .list_graphs()
            .await
            .expect("the proxy forwards to the server");

        proxy.cut();
        assert!(
            matches!(client.list_graphs().await, Err(FalkorDBError::NoConnection)),
            "the pooled connection died and the server cannot be reached to replace it"
        );

        proxy.restore();
        for attempt in 1..=3 {
            client
                .list_graphs()
                .await
                .unwrap_or_else(|err| panic!("command {attempt} after the outage failed: {err}"));
        }
    }
}

/// Every value type a query can return decodes the same over RESP2 and RESP3. RESP3 sends some
/// of them natively (a `vecf32`'s elements as doubles); the client must hide that.
#[test]
fn values_decode_the_same_over_resp2_and_resp3() {
    if skip_if_no_server() {
        return;
    }
    use falkordb::FalkorValue;
    const NAME: &str = "resp2_resp3_values";
    let query = "MATCH p = (a:A)-[r:R]->(b:B) RETURN a, r, b, p, a.d, a.b, a.pt, a.v, a.l, \
                 1.5, true, false, null, 'text', 7, [1, 'two', 3.0], {k: 1.5, f: false}";
    let decode = |protocol: redis::ProtocolVersion| -> Vec<FalkorValue> {
        let client = FalkorClientBuilder::new()
            .with_connection_info(common::connection_info(&test_server_url(), protocol))
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
        let mut graph = client.select_graph(NAME);
        graph
            .ro_query(query)
            .execute()
            .expect("query")
            .data
            .next()
            .expect("one row")
            .expect("the row decodes")
            .into_values()
    };
    let client = FalkorClientBuilder::new()
        .with_connection_info(get_test_connection_info().expect("valid connection info"))
        .build()
        .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)");
    let mut graph = client.select_graph(NAME);
    let _ = graph.delete();
    graph
        .query(
            "CREATE (:A {d: 1.5, b: true, pt: point({latitude: 1.5, longitude: 2.5}), \
             v: vecf32([1.5, 2.5]), l: [1, 2]})-[:R {w: 0.5, ok: false}]->(:B {s: 'x'})",
        )
        .execute()
        .expect("create");

    let [resp2, resp3] = common::PROTOCOLS.map(decode);
    assert_eq!(resp2, resp3);
    assert_eq!(resp2.len(), 17);
    assert!(matches!(&resp2[7], FalkorValue::Vec32(v) if v.values == vec![1.5, 2.5]));
    let _ = graph.delete();
}

/// `SCHEMA_HASH` (FalkorDB 6.2.0 and later): each query sends the hash of the names the client has
/// cached, and the reply carries the current names whenever that hash is out of date. Older servers
/// ignore the argument; there the tests check the behaviour the client always had.
mod schema_hash {
    use super::*;
    use falkordb::{FalkorSyncClient, FalkorValue, Node, Row, SyncGraph};

    /// Whether the test server answers `SCHEMA_HASH`: a FalkorDB module of 6.2.0 or later.
    fn server_has_schema_hash() -> bool {
        common::server_has_schema_hash(&test_server_url())
    }

    fn connection_info(protocol: redis::ProtocolVersion) -> FalkorConnectionInfo {
        common::connection_info(&test_server_url(), protocol)
    }

    fn sync_client(
        schema_hash: bool,
        protocol: redis::ProtocolVersion,
    ) -> FalkorSyncClient {
        FalkorClientBuilder::new()
            .with_connection_info(connection_info(protocol))
            .with_schema_hash(schema_hash)
            .build()
            .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)")
    }

    fn only_node(rows: Vec<Row>) -> Node {
        assert_eq!(rows.len(), 1, "expected one row");
        match rows.into_iter().next().unwrap().into_values().remove(0) {
            FalkorValue::Node(node) => node,
            other => panic!("expected a node, got {other:?}"),
        }
    }

    fn read_node(graph: &mut SyncGraph) -> Node {
        only_node(
            graph
                .query("MATCH (n) RETURN n")
                .execute()
                .expect("query")
                .data
                .collect::<FalkorResult<_>>()
                .expect("rows decode"),
        )
    }

    fn string(value: &str) -> FalkorValue {
        FalkorValue::String(value.to_string())
    }

    /// Client `a` caches `(:Person {name})` for `name`, then client `b` drops the graph and
    /// recreates it as `(:Movie {title})`, so ids 0 now mean `Movie` and `title`. Returns what `a`
    /// decodes afterwards.
    fn read_after_recreate(
        name: &str,
        a: &FalkorSyncClient,
    ) -> Node {
        let b = sync_client(true, common::test_protocol());
        let mut graph = a.select_graph(name);
        let _ = graph.delete();
        graph
            .query("CREATE (:Person {name: 'Alice'})")
            .execute()
            .expect("create");
        let before = read_node(&mut graph);
        assert_eq!(before.labels, vec!["Person"]);
        assert_eq!(before.properties.get("name"), Some(&string("Alice")));

        let mut other = b.select_graph(name);
        other.delete().expect("delete");
        other
            .query("CREATE (:Movie {title: 'Heat'})")
            .execute()
            .expect("recreate");

        let after = read_node(&mut graph);
        let _ = graph.delete();
        after
    }

    /// What a client that does not get names with its replies decodes after the recreate: the
    /// cached ids still look known, so it uses the old names.
    fn assert_stale(node: &Node) {
        assert_eq!(node.labels, vec!["Person"]);
        assert_eq!(node.properties.get("name"), Some(&string("Heat")));
    }

    fn assert_fresh(node: &Node) {
        assert_eq!(node.labels, vec!["Movie"]);
        assert_eq!(node.properties.get("title"), Some(&string("Heat")));
        assert_eq!(node.properties.len(), 1);
    }

    #[rstest::rstest]
    fn sync_decodes_a_recreated_graph_with_its_new_names(
        #[values(redis::ProtocolVersion::RESP2, redis::ProtocolVersion::RESP3)]
        protocol: redis::ProtocolVersion
    ) {
        if skip_if_no_server() {
            return;
        }
        let node = read_after_recreate(
            &format!("schema_hash_recreate_sync_{protocol:?}"),
            &sync_client(true, protocol),
        );
        if server_has_schema_hash() {
            assert_fresh(&node);
        } else {
            assert_stale(&node);
        }
    }

    #[test]
    fn schema_hash_off_keeps_the_old_behaviour() {
        if skip_if_no_server() {
            return;
        }
        let node = read_after_recreate(
            "schema_hash_recreate_off",
            &sync_client(false, common::test_protocol()),
        );
        assert_stale(&node);
    }

    #[test]
    fn recreating_with_the_same_names_still_decodes() {
        if skip_if_no_server() {
            return;
        }
        let client = sync_client(true, common::test_protocol());
        let mut graph = client.select_graph("schema_hash_same_names");
        let _ = graph.delete();
        graph
            .query("CREATE (:Person {name: 'Alice'})")
            .execute()
            .expect("create");
        assert_eq!(read_node(&mut graph).labels, vec!["Person"]);

        let other = sync_client(true, common::test_protocol());
        let mut recreated = other.select_graph("schema_hash_same_names");
        recreated.delete().expect("delete");
        recreated
            .query("CREATE (:Person {name: 'Bob'})")
            .execute()
            .expect("recreate");

        let node = read_node(&mut graph);
        assert_eq!(node.labels, vec!["Person"]);
        assert_eq!(node.properties.get("name"), Some(&string("Bob")));
        let _ = graph.delete();
    }

    /// A raw RESP2 connection to the test server.
    fn raw_connection() -> redis::Connection {
        redis::Client::open(test_server_url().replacen("falkor://", "redis://", 1))
            .and_then(|client| client.get_connection())
            .expect("a raw connection to the test server")
    }

    /// Watches the server with `MONITOR` and collects, in order, the `SCHEMA_HASH` argument of
    /// every `GRAPH.QUERY <graph> <query>` the server receives until [`finish`](Self::finish).
    struct SchemaHashMonitor {
        reader: std::thread::JoinHandle<Vec<String>>,
        sentinel: String,
    }

    impl SchemaHashMonitor {
        fn start(
            graph: &str,
            query: &str,
        ) -> Self {
            let mut conn = raw_connection();
            conn.set_read_timeout(Some(std::time::Duration::from_secs(30)))
                .expect("read timeout");
            conn.send_packed_command(&redis::cmd("MONITOR").get_packed_command())
                .expect("MONITOR");
            conn.recv_response().expect("MONITOR is on");
            let sentinel = format!("schema-hash-monitor-done-{graph}");
            let prefix = format!("\"GRAPH.QUERY\" \"{graph}\" \"{query}\"");
            let done = format!("\"ECHO\" \"{sentinel}\"");
            let reader = std::thread::spawn(move || {
                let mut hashes = Vec::new();
                loop {
                    let line: String =
                        redis::from_redis_value(conn.recv_response().expect("a MONITOR line"))
                            .expect("MONITOR lines are strings");
                    if line.contains(&done) {
                        return hashes;
                    }
                    if line.contains(&prefix) {
                        let (_, rest) = line
                            .split_once("\"SCHEMA_HASH\" \"")
                            .unwrap_or_else(|| panic!("no SCHEMA_HASH in {line}"));
                        hashes.push(rest.split('"').next().unwrap().to_string());
                    }
                }
            });
            Self { reader, sentinel }
        }

        fn finish(self) -> Vec<String> {
            let _: String = redis::cmd("ECHO")
                .arg(&self.sentinel)
                .query(&mut raw_connection())
                .expect("ECHO");
            self.reader.join().expect("the MONITOR reader")
        }
    }

    /// Whether a reply to `query` on `graph` sent with `SCHEMA_HASH hash` carries the hash only,
    /// i.e. the server calls `hash` current.
    fn hash_is_current(
        graph: &str,
        query: &str,
        hash: &str,
    ) -> bool {
        let reply: Vec<redis::Value> = redis::cmd("GRAPH.QUERY")
            .arg(graph)
            .arg(query)
            .arg("--compact")
            .arg("SCHEMA_HASH")
            .arg(hash)
            .query(&mut raw_connection())
            .expect("GRAPH.QUERY");
        match reply.last() {
            Some(redis::Value::Array(element)) => element.len() == 2,
            other => panic!("expected a schema element, got {other:?}"),
        }
    }

    /// A graph recreated with a prefix of its old names (`[Person] / [name]` after
    /// `[Person] / [name, age]`) is not an older version of the old graph: the cache takes its
    /// names, and later queries send its hash and get the hash alone back (#443).
    #[rstest::rstest]
    fn a_graph_recreated_with_a_prefix_of_its_names_moves_the_cache_on(
        #[values(redis::ProtocolVersion::RESP2, redis::ProtocolVersion::RESP3)]
        protocol: redis::ProtocolVersion
    ) {
        if skip_if_no_server() {
            return;
        }
        let name = format!("schema_hash_prefix_recreate_{protocol:?}");
        const READ: &str = "MATCH (n) RETURN n";
        let a = sync_client(true, protocol);
        let b = sync_client(true, protocol);
        let mut graph = a.select_graph(&name);
        let mut writer = b.select_graph(&name);
        let _ = writer.delete();
        writer
            .query("CREATE (:Person {name: 'a', age: 1})")
            .execute()
            .expect("create");

        let monitor = SchemaHashMonitor::start(&name, READ);
        let before = read_node(&mut graph);
        assert_eq!(before.labels, vec!["Person"]);
        assert_eq!(before.properties.len(), 2);

        writer.delete().expect("delete");
        writer
            .query("CREATE (:Person {name: 'b'})")
            .execute()
            .expect("recreate");
        for _ in 0..3 {
            let node = read_node(&mut graph);
            assert_eq!(node.labels, vec!["Person"]);
            assert_eq!(node.properties.get("name"), Some(&string("b")));
            assert_eq!(node.properties.len(), 1);
        }
        let sent = monitor.finish();
        assert_eq!(sent.len(), 4, "SCHEMA_HASH sent by each read: {sent:?}");

        if server_has_schema_hash() {
            let (old, recreated) = (&sent[1], &sent[2]);
            assert_eq!(sent[0], "0", "nothing cached yet: {sent:?}");
            assert_ne!(old, "0", "the first read cached the old names: {sent:?}");
            assert_ne!(
                recreated, old,
                "the reply after the recreate replaced the cache: {sent:?}"
            );
            assert_eq!(sent[3], *recreated, "the cache kept the new hash: {sent:?}");
            assert!(
                hash_is_current(&name, READ, recreated),
                "the hash sent after the recreate is the server's current one, so those replies \
                 carry the hash alone"
            );
        } else {
            // The server sends no schema element, so the cache never holds a hash to send.
            assert!(sent.iter().all(|hash| hash == "0"), "{sent:?}");
        }
        let _ = writer.delete();
    }

    #[test]
    fn a_write_that_adds_names_decodes_them() {
        if skip_if_no_server() {
            return;
        }
        for schema_hash in [true, false] {
            let client = sync_client(schema_hash, common::test_protocol());
            let mut graph = client.select_graph("schema_hash_write_adds_names");
            let _ = graph.delete();
            let rows: Vec<Row> = graph
                .query(
                    "CREATE (a:Author {name: 'Le Guin'})-[w:WROTE {year: 1969}]->\
                     (b:Book {title: 'The Left Hand of Darkness'}) RETURN a, w, b",
                )
                .execute()
                .expect("create")
                .data
                .collect::<FalkorResult<_>>()
                .expect("rows decode");
            let values = rows.into_iter().next().expect("one row").into_values();
            let [FalkorValue::Node(author), FalkorValue::Edge(wrote), FalkorValue::Node(book)] =
                values.as_slice()
            else {
                panic!("expected node, edge, node: {values:?}");
            };
            assert_eq!(author.labels, vec!["Author"]);
            assert_eq!(author.properties.get("name"), Some(&string("Le Guin")));
            assert_eq!(wrote.relationship_type, "WROTE");
            assert_eq!(wrote.properties.get("year"), Some(&FalkorValue::I64(1969)));
            assert_eq!(book.labels, vec!["Book"]);
            assert_eq!(
                book.properties.get("title"),
                Some(&string("The Left Hand of Darkness"))
            );
            let _ = graph.delete();
        }
    }

    #[test]
    fn a_batch_reads_names_added_earlier_in_the_batch() {
        if skip_if_no_server() {
            return;
        }
        let client = sync_client(true, common::test_protocol());
        let mut graph = client.select_graph("schema_hash_batch");
        let _ = graph.delete();
        graph
            .query("CREATE (:Gone {old: 1})")
            .execute()
            .expect("create");
        read_node(&mut graph);
        // Another client recreates the graph, so ids 0 now mean `Seed` and `k`.
        let other = sync_client(true, common::test_protocol());
        let mut recreated = other.select_graph("schema_hash_batch");
        recreated.delete().expect("delete");
        recreated
            .query("CREATE (:Seed {k: 1})")
            .execute()
            .expect("recreate");
        let supported = server_has_schema_hash();

        // A batch that only reads names the cache has under other ids: nothing in it can trigger
        // a refresh, so only the names in its reply can make it right.
        let mut batch = graph.batch();
        batch.ro_query("MATCH (n:Seed) RETURN n");
        let mut results = batch.execute().expect("batch");
        let seed = only_node(results.pop().unwrap().expect("seed read").data);
        if supported {
            assert_eq!(seed.labels, vec!["Seed"]);
            assert_eq!(seed.properties.get("k"), Some(&FalkorValue::I64(1)));
        } else {
            // Without names in the replies, the cached ids decode with the old names.
            assert_eq!(seed.labels, vec!["Gone"]);
            assert_eq!(seed.properties.get("old"), Some(&FalkorValue::I64(1)));
        }

        // A write that adds names, then reads of them, in one batch.
        let mut batch = graph.batch();
        batch.query("CREATE (:Added {fresh: 'yes'})");
        batch.ro_query("MATCH (n:Added) RETURN n");
        batch.ro_query("MATCH (n:Seed) RETURN n");
        let mut results = batch.execute().expect("batch");
        assert_eq!(results.len(), 3);
        let seed = only_node(results.pop().unwrap().expect("seed read").data);
        let added = only_node(results.pop().unwrap().expect("added read").data);
        assert_eq!(seed.labels, vec!["Seed"]);
        assert_eq!(added.labels, vec!["Added"]);
        assert_eq!(added.properties.get("fresh"), Some(&string("yes")));

        // The cache took the batch's names: a later query decodes the new label too.
        let node = only_node(
            graph
                .query("MATCH (n:Added) RETURN n")
                .execute()
                .expect("query")
                .data
                .collect::<FalkorResult<_>>()
                .expect("rows decode"),
        );
        assert_eq!(node.labels, vec!["Added"]);
        let _ = graph.delete();
    }

    #[test]
    fn procedures_decode_with_schema_hash() {
        if skip_if_no_server() {
            return;
        }
        let client = sync_client(true, common::test_protocol());
        let mut graph = client.select_graph("schema_hash_procedures");
        let _ = graph.delete();
        graph
            .query("CREATE (:Indexed {k: 1})")
            .execute()
            .expect("create");
        graph
            .create_index(
                falkordb::IndexType::Range,
                falkordb::EntityType::Node,
                "Indexed",
                &["k"],
                None,
            )
            .expect("index");
        let indices = graph.list_indices().expect("list indices").data;
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].index_label, "Indexed");
        let _ = graph.delete();
    }

    #[cfg(feature = "tokio")]
    mod asynchronous {
        use super::*;
        use futures::TryStreamExt;

        async fn async_client(schema_hash: bool) -> falkordb::FalkorAsyncClient {
            FalkorClientBuilder::new_async()
                .with_connection_info(connection_info(common::test_protocol()))
                .with_schema_hash(schema_hash)
                .build()
                .await
                .expect("a FalkorDB server must be reachable (set SKIP_INTEGRATION_TESTS to skip)")
        }

        async fn read_node(graph: &mut falkordb::AsyncGraph) -> Node {
            only_node(
                graph
                    .query("MATCH (n) RETURN n")
                    .execute()
                    .await
                    .expect("query")
                    .data
                    .try_collect()
                    .await
                    .expect("rows decode"),
            )
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn async_decodes_a_recreated_graph_with_its_new_names() {
            if skip_if_no_server() {
                return;
            }
            let client = async_client(true).await;
            let mut graph = client.select_graph("schema_hash_recreate_async");
            let _ = graph.delete().await;
            graph
                .query("CREATE (:Person {name: 'Alice'})")
                .execute()
                .await
                .expect("create");
            assert_eq!(read_node(&mut graph).await.labels, vec!["Person"]);

            let other = async_client(true).await;
            let mut recreated = other.select_graph("schema_hash_recreate_async");
            recreated.delete().await.expect("delete");
            recreated
                .query("CREATE (:Movie {title: 'Heat'})")
                .execute()
                .await
                .expect("recreate");

            let node = read_node(&mut graph).await;
            if server_has_schema_hash() {
                assert_fresh(&node);
            } else {
                assert_stale(&node);
            }
            let _ = graph.delete().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn async_batch_reads_names_added_earlier_in_the_batch() {
            if skip_if_no_server() {
                return;
            }
            let client = async_client(true).await;
            let mut graph = client.select_graph("schema_hash_batch_async");
            let _ = graph.delete().await;
            graph
                .query("CREATE (:Gone {old: 1})")
                .execute()
                .await
                .expect("create");
            read_node(&mut graph).await;
            let other = async_client(true).await;
            let mut recreated = other.select_graph("schema_hash_batch_async");
            recreated.delete().await.expect("delete");
            recreated
                .query("CREATE (:Seed {k: 1})")
                .execute()
                .await
                .expect("recreate");

            let mut batch = graph.batch();
            batch.ro_query("MATCH (n:Seed) RETURN n");
            let mut results = batch.execute().await.expect("batch");
            let seed = only_node(results.pop().unwrap().expect("seed read").data);
            if server_has_schema_hash() {
                assert_eq!(seed.labels, vec!["Seed"]);
            } else {
                assert_eq!(seed.labels, vec!["Gone"]);
            }

            let mut batch = graph.batch();
            batch.query("CREATE (:Added {fresh: 'yes'})");
            batch.ro_query("MATCH (n:Added) RETURN n");
            batch.ro_query("MATCH (n:Seed) RETURN n");
            let mut results = batch.execute().await.expect("batch");
            let seed = only_node(results.pop().unwrap().expect("seed read").data);
            let added = only_node(results.pop().unwrap().expect("added read").data);
            assert_eq!(seed.labels, vec!["Seed"]);
            assert_eq!(added.labels, vec!["Added"]);
            assert_eq!(added.properties.get("fresh"), Some(&string("yes")));
            let _ = graph.delete().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn async_procedures_decode_with_schema_hash() {
            if skip_if_no_server() {
                return;
            }
            let client = async_client(true).await;
            let mut graph = client.select_graph("schema_hash_procedures_async");
            let _ = graph.delete().await;
            graph
                .query("CREATE (:Indexed {k: 1})")
                .execute()
                .await
                .expect("create");
            graph
                .create_index(
                    falkordb::IndexType::Range,
                    falkordb::EntityType::Node,
                    "Indexed",
                    &["k"],
                    None,
                )
                .await
                .expect("index");
            let indices = graph.list_indices().await.expect("list indices").data;
            assert_eq!(indices.len(), 1);
            assert_eq!(indices[0].index_label, "Indexed");
            let _ = graph.delete().await;
        }
    }
}
