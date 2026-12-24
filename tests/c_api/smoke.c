/* Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include <stdio.h>
#include <string.h>

#include "neug/c/neug.h"

static neug_string_view text(const char* value) {
  neug_string_view out = {value, strlen(value)};
  return out;
}

/* The fixture contains three vertices. The queue doubles as the visited set.
 * No adjacency list or raw CSR record survives the callback. */
static neug_status bfs(const neug_graph_view* graph, void* data,
                       neug_error** error) {
  int64_t queue[3] = {*(const int64_t*) data};
  size_t end = 1;
  for (size_t head = 0; head < end; ++head) {
    neug_edge_cursor edges;
    neug_status status =
        neug_graph_edges(graph, queue[head], NEUG_OUTGOING, &edges, error);
    if (status != NEUG_OK)
      return status;
    neug_edge_cursor weighted;
    neug_edge_span run;
    uint8_t complete;
    status = neug_graph_open_row(graph, queue[head], NEUG_OUTGOING, &run,
                                 &weighted, &complete, error);
    if (status == NEUG_OK && !complete)
      status = neug_graph_edges_next_span(&weighted, &run, error);
    if (status != NEUG_OK)
      return status;
    if (run.neighbors.count && (run.weights || run.constant_weight != 1.0))
      return NEUG_ERROR_INTERNAL;
    for (;;) {
      neug_neighbor_span span;
      status = neug_graph_neighbors_next_span(&edges, &span, error);
      if (status != NEUG_OK)
        return status;
      if (!span.count)
        break;
      for (size_t i = 0; i < span.count; ++i) {
        uint32_t local;
        memcpy(&local, span.data + i * span.stride, sizeof(local));
        int64_t node = (int64_t) (span.id_prefix | local);
        size_t j = 0;
        while (j < end && queue[j] != node)
          ++j;
        if (j == end) {
          if (end == 3)
            return NEUG_ERROR_INTERNAL;
          queue[end++] = node;
        }
      }
    }
  }
  return end == 3 ? NEUG_OK : NEUG_ERROR_INTERNAL;
}

int main(int argc, char** argv) {
  neug_database* db = NULL;
  neug_connection* connection = NULL;
  neug_result* result = NULL;
  neug_error* error = NULL;
  neug_db_options options;
  neug_value_view value = {0};
  int64_t count = 0;
  int64_t start = 0;
  const char* setup[] = {
      "CREATE NODE TABLE N(id INT64, PRIMARY KEY(id));",
      "CREATE REL TABLE LINK(FROM N TO N);",
      "CREATE (:N {id:1}), (:N {id:2}), (:N {id:3});",
      ("MATCH (a:N {id:1}), (b:N {id:2}), (c:N {id:3}) "
       "CREATE (a)-[:LINK]->(b), (b)-[:LINK]->(c), (c)-[:LINK]->(a);"),
      "CALL project_graph('cycle', ['N'], {'[N,LINK,N]':''});",
      "MATCH (a:N {id:1}) RETURN id(a);"};
  neug_status status = NEUG_OK;
  int success = 0;
#define CHECK(call)        \
  do {                     \
    status = (call);       \
    if (status != NEUG_OK) \
      goto cleanup;        \
  } while (0)
  if (argc != 2) {
    fprintf(stderr, "Usage: %s <empty-database-directory>\n", argv[0]);
    return 2;
  }
  neug_db_options_init(&options);
  options.path = text(argv[1]);
  CHECK(neug_db_open(&options, &db, &error));
  CHECK(neug_db_connect(db, &connection, &error));
  /* An invalid query must return an error; after releasing it, the connection
   * must remain usable. */
  status = neug_query(connection, text("RETURN ("), text(""), &result, &error);
  if (status == NEUG_OK || error == NULL || result != NULL) {
    fprintf(stderr, "Invalid query did not return the expected error\n");
    goto cleanup;
  }
  neug_error_destroy(&error);
  CHECK(neug_query(connection, text("RETURN CAST($value, 'INT64');"),
                   text("{\"value\":42}"), &result, &error));
  CHECK(neug_result_get_value(result, 0, 0, &value, &error));
  CHECK(neug_value_get_int64(&value, &count, &error));
  if (count != 42) {
    fprintf(stderr, "Expected 42 from parameterized query\n");
    goto cleanup;
  }
  for (size_t i = 0; i < sizeof(setup) / sizeof(setup[0]); ++i) {
    neug_result_destroy(&result);
    CHECK(neug_query(connection, text(setup[i]), text(""), &result, &error));
  }
  CHECK(neug_result_get_value(result, 0, 0, &value, &error));
  CHECK(neug_value_get_int64(&value, &start, &error));
  CHECK(neug_connection_read_graph(connection, text("cycle"), text(""),
                                   text(""), bfs, &start, &error));
  success = 1;
cleanup:
  if (status != NEUG_OK) {
    neug_string_view message = neug_error_message(error);
    fprintf(stderr, "%d: %.*s\n", (int) status, (int) message.size,
            message.data ? message.data : "");
  }
  neug_error_destroy(&error);
  neug_result_destroy(&result);
  if (connection) {
    if (neug_connection_destroy(&connection, &error) != NEUG_OK)
      success = 0;
    neug_error_destroy(&error);
  }
  if (db) {
    if (neug_db_close(db, &error) != NEUG_OK)
      success = 0;
    neug_error_destroy(&error);
    if (neug_db_destroy(&db, &error) != NEUG_OK)
      success = 0;
    neug_error_destroy(&error);
  }
  return success ? 0 : 1;
}
