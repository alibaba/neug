/** Copyright 2026 Alibaba Group Holding Limited.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
#ifndef NEUG_C_NEUG_H
#define NEUG_C_NEUG_H

#include <stddef.h>
#include <stdint.h>

/* Self-contained C/C++ header: no other NeuG headers are required.
 * NeuG builds define NEUG_EXPORTS; shared-library consumers leave it unset.
 * Define NEUG_STATIC_DEFINE only when linking a static NeuG library.
 */
#ifndef NEUG_C_API
#if defined(NEUG_STATIC_DEFINE)
#define NEUG_C_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#if defined(NEUG_EXPORTS)
#define NEUG_C_API __declspec(dllexport)
#else
#define NEUG_C_API __declspec(dllimport)
#endif
#else
#define NEUG_C_API __attribute__((visibility("default")))
#endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* C ABI version, not the NeuG product version or a runtime version query.
 * Existing function signatures, constant values, and public struct layouts
 * remain unchanged within an ABI version. New functions require a NeuG release
 * that provides them. Do not mix headers and libraries with different ABIs.
 */
#define NEUG_C_API_VERSION 1

typedef int32_t neug_status;
enum {
  NEUG_OK = 0,
  NEUG_ERROR_PERMISSION = 1001,
  NEUG_ERROR_DATABASE_LOCKED = 1004,
  NEUG_ERROR_INVALID_ARGUMENT = 1009,
  NEUG_ERROR_NOT_FOUND = 1010,
  NEUG_ERROR_NOT_SUPPORTED = 1011,
  NEUG_ERROR_INTERNAL = 1012,
  NEUG_ERROR_ILLEGAL_STATE = 1013,
  NEUG_ERROR_IO = 1014,
  NEUG_ERROR_BAD_ENCODING = 1015,
  NEUG_ERROR_NO_CHECKPOINT = 1018,
  NEUG_ERROR_CONNECTION_CLOSED = 2003,
  NEUG_ERROR_COMPILATION = 3000,
  NEUG_ERROR_QUERY = 3001,
  NEUG_ERROR_TRANSACTION = 4001,
  NEUG_ERROR_TYPE = 5003,
  NEUG_ERROR_OVERFLOW = 5004,
  NEUG_ERROR_INDEX = 5005,
  NEUG_ERROR_OUT_OF_MEMORY = 8001
};

typedef int32_t neug_type;
enum {
  NEUG_TYPE_NULL = 0,
  NEUG_TYPE_BOOL,
  NEUG_TYPE_INT32,
  NEUG_TYPE_UINT32,
  NEUG_TYPE_INT64,
  NEUG_TYPE_UINT64,
  NEUG_TYPE_FLOAT,
  NEUG_TYPE_DOUBLE,
  NEUG_TYPE_STRING,
  NEUG_TYPE_DATE,
  NEUG_TYPE_TIMESTAMP,
  NEUG_TYPE_INTERVAL,
  NEUG_TYPE_LIST,
  NEUG_TYPE_STRUCT,
  NEUG_TYPE_TUPLE,
  NEUG_TYPE_NODE,
  NEUG_TYPE_RELATIONSHIP,
  NEUG_TYPE_PATH,
  NEUG_TYPE_OBJECT,
  NEUG_TYPE_UNKNOWN
};

typedef struct neug_database neug_database;
typedef struct neug_connection neug_connection;
typedef struct neug_result neug_result;
typedef struct neug_error neug_error;
typedef struct neug_string neug_string;
typedef struct neug_graph_view neug_graph_view;

/* UTF-8 byte ranges need not be zero-terminated. Never free a borrowed view. */
typedef struct {
  const char* data;
  size_t size;
} neug_string_view;

/* Copyable, borrowed locator. Treat all fields as private. Valid until its
 * result is destroyed, including across further reads and connection closure.
 * It does NOT keep the result alive. Never use a locator after result destroy.
 */
typedef struct {
  const void* _owner;
  const void* _data;
  uint64_t _index;
  uint32_t _source;
} neug_value_view;

/* Initialize with neug_db_options_init. read_only is 0 (default) or 1.
 * path is copied by open. An empty path, ":memory" or ":memory:" opens a
 * temporary database; otherwise use a writable application data directory.
 * Uses one execution slot and saves persistent databases when closed.
 * This struct has a fixed layout in ABI v1. struct_size validates
 * initialization; it does not permit appending fields or increasing the size
 * written by init in later releases.
 */
typedef struct {
  size_t struct_size;
  neug_string_view path;
  uint8_t read_only;
} neug_db_options;

enum {
  NEUG_BUFFER_IN_MEMORY = 0,
  NEUG_BUFFER_SYNC_TO_FILE = 1,
  NEUG_BUFFER_HUGE_PAGE_PREFERRED = 2
};

/* Fixed-layout configuration for neug_db_open_with_config. Initialize with
 * neug_db_config_init. Boolean options must be 0 or 1. A max_thread_num of 0
 * selects hardware concurrency. An empty planner selects the default (gopt).
 * String inputs are copied by open. */
typedef struct {
  size_t struct_size;
  neug_string_view path;
  neug_string_view planner;
  int32_t max_thread_num;
  uint8_t read_only;
  uint8_t checkpoint_on_close;
  uint8_t auto_load_extension;
  uint8_t wal_sync_full;
  uint8_t buffer_strategy;
} neug_db_config;

/* Calls are synchronous. Serialize operations on a database/connection with
 * lifecycle changes; read-write databases allow one connection. Independent
 * result reads may be concurrent while their result remains alive.
 *
 * Fallible functions return the status code. Optional out_error supplies a
 * detailed message and must point to NULL.
 * When output pointer preconditions hold (including *out_error being NULL),
 * failure leaves new object outputs NULL and zeroes value/view outputs. Misused
 * output pointers have no such guarantee. Release an existing output before
 * reuse. Input handles must be live: NULL is checked, but arbitrary/dangling
 * pointer copies cannot be validated. Core status numbers are preserved, even
 * if not named above. Exceptions never escape this boundary. OUT_OF_MEMORY can
 * be returned without an error object.
 */
NEUG_C_API const char* neug_version(void);
NEUG_C_API neug_string_view neug_error_message(const neug_error* error);
NEUG_C_API void neug_error_destroy(neug_error** error);
/* Returned strings own their data. The view lasts until string_destroy. */
NEUG_C_API neug_string_view neug_string_data(const neug_string* string);
NEUG_C_API void neug_string_destroy(neug_string** string);

/* Configure process-wide logging once, unless already initialized by the host.
 * verbose enables informational logs on stderr. */
NEUG_C_API neug_status neug_init_logging(uint8_t verbose,
                                         neug_error** out_error);
NEUG_C_API void neug_db_options_init(neug_db_options* options);
NEUG_C_API neug_status neug_db_open(const neug_db_options* options,
                                    neug_database** out_db,
                                    neug_error** out_error);
NEUG_C_API void neug_db_config_init(neug_db_config* config);
NEUG_C_API neug_status neug_db_open_with_config(const neug_db_config* config,
                                                neug_database** out_db,
                                                neug_error** out_error);
NEUG_C_API neug_status neug_db_is_closed(const neug_database* db,
                                         uint8_t* out_closed,
                                         neug_error** out_error);
/* Close also closes connections, rolls back unfinished transactions, and may
 * fail during checkpointing. The handle survives failure; inspect is_closed.
 * Closed connections do not become usable again if database close is retried.
 */
NEUG_C_API neug_status neug_db_close(neug_database* db, neug_error** out_error);
/* Destroy refuses a still-open database. On success *db becomes NULL. */
NEUG_C_API neug_status neug_db_destroy(neug_database** db,
                                       neug_error** out_error);
NEUG_C_API neug_status neug_db_connect(neug_database* db,
                                       neug_connection** out_connection,
                                       neug_error** out_error);
NEUG_C_API neug_status
neug_connection_is_closed(const neug_connection* connection,
                          uint8_t* out_closed, neug_error** out_error);
/* Closes the connection, rolls back any active transaction, and sets NULL. */
NEUG_C_API neug_status neug_connection_destroy(neug_connection** connection,
                                               neug_error** out_error);

/* A projected graph is borrowed for one synchronous callback, on the calling
 * thread. The callback returns a neug_status and may pass out_error to a
 * failing traversal call. Do not unwind or longjmp across the C boundary.
 * The view, all cursors and all spans expire when the callback returns.
 * Node IDs use the same signed 64-bit internal IDs as Cypher id(node). */
typedef int32_t (*neug_graph_read_callback)(const neug_graph_view* graph,
                                            void* user_data,
                                            neug_error** out_error);

/* Read a named project_graph projection on an idle connection. An empty
 * parameters_json means {}. An empty weight_property gives each edge weight
 * 1.0. Otherwise every projected relationship must have that numeric property.
 * A missing or nonnumeric property fails before the callback with
 * NEUG_ERROR_TYPE. Missing either CSR direction fails with
 * NEUG_ERROR_NOT_SUPPORTED. Do not reuse or destroy this connection from the
 * callback. As with a query, the caller must keep the database open until this
 * function returns. A nonzero callback status terminates the read and is
 * returned to the caller. Existing embedded concurrency rules still apply. */
NEUG_C_API neug_status neug_connection_read_graph(
    neug_connection* connection, neug_string_view projection,
    neug_string_view parameters_json, neug_string_view weight_property,
    neug_graph_read_callback callback, void* user_data, neug_error** out_error);

/* Caller-owned, allocation-free cursors. Treat their fields as private.
 * Initialize with graph_nodes or graph_edges. No destruction is required.
 * On successful exhaustion next sets has_value to 0. */
typedef struct {
  const neug_graph_view* _graph;
  size_t _label;
  uint32_t _next;
} neug_node_cursor;
typedef struct {
  unsigned char _state[64];
} neug_edge_cursor;

enum { NEUG_OUTGOING = 0, NEUG_INCOMING = 1 };
typedef struct {
  int64_t source;
  int64_t target;
  uint32_t relationship_type;
  double weight;
} neug_graph_edge;

NEUG_C_API neug_status neug_graph_nodes(const neug_graph_view* graph,
                                        neug_node_cursor* out_cursor,
                                        neug_error** out_error);
NEUG_C_API neug_status neug_graph_nodes_next(neug_node_cursor* cursor,
                                             int64_t* out_node,
                                             uint8_t* has_value,
                                             neug_error** out_error);
/* Advance the same cursor over consecutive visible node IDs. The IDs are
 * out_first + i for 0 <= i < out_count. A zero count means exhaustion.
 * A run never crosses a label and may contain just one node. */
NEUG_C_API neug_status neug_graph_nodes_next_range(neug_node_cursor* cursor,
                                                   int64_t* out_first,
                                                   size_t* out_count,
                                                   neug_error** out_error);
/* Returns parallel edges separately, always in their original orientation.
 * The starting node must belong to the projection. Reading an individual
 * edge with a NULL weight returns NEUG_ERROR_TYPE. */
NEUG_C_API neug_status neug_graph_edges(const neug_graph_view* graph,
                                        int64_t node, uint8_t direction,
                                        neug_edge_cursor* out_cursor,
                                        neug_error** out_error);
NEUG_C_API neug_status neug_graph_edges_next(neug_edge_cursor* cursor,
                                             neug_graph_edge* out_edge,
                                             uint8_t* has_value,
                                             neug_error** out_error);

/* A zero-copy run of visible neighbors in one CSR row. For 0 <= i < count,
 * memcpy a native uint32_t from data + i * stride. The neighbor ID is
 * (int64_t)(id_prefix | local_id). Only those four bytes per entry are
 * readable. Do not access padding, properties, timestamps or skipped records.
 * A filtered row may produce multiple spans. A zero count means exhaustion.
 * This advances the same cursor as edges_next, without decoding weights. */
typedef struct {
  const unsigned char* data;
  size_t count;
  size_t stride;
  uint64_t id_prefix;
} neug_neighbor_span;
NEUG_C_API neug_status neug_graph_neighbors_next_span(
    neug_edge_cursor* cursor, neug_neighbor_span* out_span,
    neug_error** out_error);

/* A neighbor window can include several runs in one physical CSR row.
 * Decode first as a normal span, then visit set bits of tail_mask in
 * increasing order. For bit i, read a uint32_t at
 * first.data + (first.count + i) * first.stride with the same id_prefix.
 * No other bytes are readable. When tail_mask is nonzero, first.count
 * is positive and all selected positions lie within 64 slots of first.data.
 * An ordinary contiguous span may be longer. The borrow ends on return
 * from the graph callback. */
enum {
  NEUG_WINDOW_MORE = 0,
  NEUG_WINDOW_END = 1,
  NEUG_WINDOW_COMPLETE_ROW = 2
};
typedef struct {
  neug_neighbor_span first;
  uint64_t tail_mask;
  uint8_t state;
} neug_neighbor_window;

/* Open a neighbor-only row. Both outputs are required. Consume the window
 * before inspecting state. MORE leaves a cursor immediately after the
 * window, even when first.count is zero (lazy open). END finishes this
 * traversal. Only COMPLETE_ROW permits reusing first for the same node and
 * direction in this callback, including empty rows. Ignore the cursor for
 * both terminal states. Opening never evaluates a new edge predicate. */
NEUG_C_API neug_status neug_graph_open_neighbor_window(
    const neug_graph_view* graph, int64_t node, uint8_t direction,
    neug_neighbor_window* out_window, neug_edge_cursor* out_cursor,
    neug_error** out_error);
/* Advance a live edge cursor past all returned neighbors. MORE guarantees
 * a nonempty window on this call. END can include a final nonempty window.
 * As with open, only use the cursor again after MORE. */
NEUG_C_API neug_status neug_graph_neighbors_next_window(
    neug_edge_cursor* cursor, neug_neighbor_window* out_window,
    neug_error** out_error);

/* Like neighbors_next_span, including its cursor and callback lifetime rules.
 * A nonempty span contains one relationship type. If weights is non-NULL,
 * memcpy the native numeric value from weights + i * neighbors.stride,
 * using weight_type (NEUG_TYPE_INT32, UINT32, INT64, UINT64, FLOAT or DOUBLE).
 * Only those bytes are readable. Otherwise use constant_weight for every
 * entry (weight_type is NEUG_TYPE_DOUBLE). This covers unit weights and
 * single entries read from separate property columns. A NULL property returns
 * NEUG_ERROR_TYPE when that entry is reached. */
typedef struct {
  neug_neighbor_span neighbors;
  const unsigned char* weights;
  double constant_weight;
  neug_type weight_type;
  uint32_t relationship_type;
} neug_edge_span;
NEUG_C_API neug_status neug_graph_edges_next_span(neug_edge_cursor* cursor,
                                                  neug_edge_span* out_span,
                                                  neug_error** out_error);

/* Open a row for either weighted or neighbor-only traversal. On success:
 * - If out_complete is 1, out_span holds the entire row, including an empty
 *   row. It can be reused for the same node and direction until this callback
 *   returns. Ignore out_cursor.
 * - If out_complete is 0, out_span is empty and out_cursor starts BEFORE the
 *   first edge, exactly as with neug_graph_edges.
 * All outputs are required. Decoding follows neug_graph_edges_next_span. */
NEUG_C_API neug_status neug_graph_open_row(const neug_graph_view* graph,
                                           int64_t node, uint8_t direction,
                                           neug_edge_span* out_span,
                                           neug_edge_cursor* out_cursor,
                                           uint8_t* out_complete,
                                           neug_error** out_error);

/* begin starts an explicit transaction; nested transactions are unsupported.
 * An engine query failure or a failed write-transaction commit leaves the
 * transaction rollback-only: query, begin and commit cannot continue until
 * rollback succeeds. Alternatively, destroy the connection to roll it back.
 * C API input validation failures before engine execution do not change the
 * transaction state. Always check commit/rollback status and report failures.
 */
NEUG_C_API neug_status neug_connection_begin(neug_connection* connection,
                                             uint8_t read_only,
                                             neug_error** out_error);
NEUG_C_API neug_status neug_connection_commit(neug_connection* connection,
                                              neug_error** out_error);
NEUG_C_API neug_status neug_connection_rollback(neug_connection* connection,
                                                neug_error** out_error);
/* True for both usable and rollback-only transactions; not a readiness check.
 */
NEUG_C_API neug_status
neug_connection_has_transaction(const neug_connection* connection,
                                uint8_t* out_active, neug_error** out_error);
/* Return the schema in JSON, including uncommitted changes visible here. */
NEUG_C_API neug_status
neug_connection_get_schema(const neug_connection* connection,
                           neug_string** out_schema, neug_error** out_error);
/* query may contain $name placeholders. parameters_json is a UTF-8 JSON
 * object mapping names (without '$') to values. A zero-length view or "{}"
 * means no parameters. Both inputs are copied during this synchronous call.
 * Invalid JSON, a non-object root, or nesting deeper than 64 is rejected
 * before query execution. Values are converted using the engine's parameter
 * types; unused parameters are ignored. Supply every referenced parameter.
 * Use CAST($name, 'TYPE') when the query does not determine its type.
 * JSON null produces a typed NULL. Non-null inputs support BOOL, INT32/UINT32,
 * INT64/UINT64, FLOAT/DOUBLE, STRING, DATE, TIMESTAMP, INTERVAL, LIST and
 * ARRAY; STRUCT and graph-object parameters are unsupported. Integer inputs
 * must fit the target signed/unsigned width (no fractional or string inputs).
 * DATE/TIMESTAMP accept signed epoch-millisecond integers or date/time strings;
 * INTERVAL accepts a string. LIST/ARRAY accept JSON arrays, converting each
 * element to the declared child type; ARRAY also requires the declared length.
 * The engine infers the access mode from the query.
 * Inspect schema with ordinary queries, e.g. CALL SHOW_NODE_TABLES() RETURN *.
 */
NEUG_C_API neug_status neug_query(neug_connection* connection,
                                  neug_string_view query,
                                  neug_string_view parameters_json,
                                  neug_result** out_result,
                                  neug_error** out_error);
/* Like neug_query, with an explicit Cypher access mode: read/r, insert/i,
 * update/u, schema/s. An empty view lets the engine infer the mode.
 * Empty queries are passed to the engine. JSON additionally accepts the
 * literals NaN, Infinity and -Infinity for floating-point parameters. */
NEUG_C_API neug_status neug_query_with_mode(neug_connection* connection,
                                            neug_string_view query,
                                            neug_string_view access_mode,
                                            neug_string_view parameters_json,
                                            neug_result** out_result,
                                            neug_error** out_error);

NEUG_C_API void neug_result_destroy(neug_result** result);
/* Decode a serialized NeuG QueryResponse. Input is a byte range and may
 * contain zero bytes. */
NEUG_C_API neug_status neug_result_from_bytes(neug_string_view bytes,
                                              neug_result** out_result,
                                              neug_error** out_error);
/* Return NEUG_ERROR_BAD_ENCODING if the result cannot be encoded as JSON,
 * for example if a value is NaN or infinity. */
NEUG_C_API neug_status neug_result_get_bolt_response(const neug_result* result,
                                                     neug_string** out_json,
                                                     neug_error** out_error);
/* Return profile metrics as JSON, or {} when there is no profile. */
NEUG_C_API neug_status neug_result_get_profile_metrics(
    const neug_result* result, neug_string** out_json, neug_error** out_error);
NEUG_C_API neug_status neug_result_row_count(const neug_result* result,
                                             uint64_t* out_count,
                                             neug_error** out_error);
NEUG_C_API neug_status neug_result_column_count(const neug_result* result,
                                                uint64_t* out_count,
                                                neug_error** out_error);
NEUG_C_API neug_status neug_result_column_name(const neug_result* result,
                                               uint64_t column,
                                               neug_string_view* out_name,
                                               neug_error** out_error);
/* Column type is available even for an empty result. */
NEUG_C_API neug_status neug_result_column_type(const neug_result* result,
                                               uint64_t column,
                                               neug_type* out_type,
                                               neug_error** out_error);
/* Row and column indexes are zero-based. */
NEUG_C_API neug_status neug_result_get_value(const neug_result* result,
                                             uint64_t row, uint64_t column,
                                             neug_value_view* out_value,
                                             neug_error** out_error);
NEUG_C_API neug_status neug_value_type(const neug_value_view* value,
                                       neug_type* out_type,
                                       neug_error** out_error);
NEUG_C_API neug_status neug_value_is_null(const neug_value_view* value,
                                          uint8_t* out_null,
                                          neug_error** out_error);
/* Result reader guide (check is_null first; type alone does not identify NULL):
 * BOOL                         get_bool (0 or 1)
 * INT32, INT64                 get_int64
 * UINT32, UINT64               get_uint64
 * FLOAT, DOUBLE                get_double
 * STRING, INTERVAL             get_string (borrowed UTF-8 bytes)
 * DATE, TIMESTAMP              get_int64 (epoch milliseconds)
 * LIST, TUPLE                  size + child
 * STRUCT, OBJECT, NODE,
 * RELATIONSHIP, PATH           size + field_name + child
 * NULL                         no scalar getter; use is_null
 * UNKNOWN                      no generic decoding contract
 * Fixed-size arrays are exposed as LIST. Recursively inspect child values.
 * Scalar getters and container reads reject NULL or incompatible types with
 * NEUG_ERROR_TYPE. Integer range failures return NEUG_ERROR_OVERFLOW; row,
 * column and child indexes outside their valid range return NEUG_ERROR_INDEX.
 */
NEUG_C_API neug_status neug_value_get_bool(const neug_value_view* value,
                                           uint8_t* out_value,
                                           neug_error** out_error);
/* Integer getters widen without loss and check range; never pass through a
 * double. DATE/TIMESTAMP get_int64 returns epoch milliseconds. */
NEUG_C_API neug_status neug_value_get_int64(const neug_value_view* value,
                                            int64_t* out_value,
                                            neug_error** out_error);
NEUG_C_API neug_status neug_value_get_uint64(const neug_value_view* value,
                                             uint64_t* out_value,
                                             neug_error** out_error);
/* Also accepts integers, but conversion may round values outside [-2^53, 2^53]
 * without an error. Use integer getters to preserve all 64 bits. Rejects
 * DATE/TIMESTAMP; read those with get_int64 instead.
 */
NEUG_C_API neug_status neug_value_get_double(const neug_value_view* value,
                                             double* out_value,
                                             neug_error** out_error);
NEUG_C_API neug_status neug_value_get_string(const neug_value_view* value,
                                             neug_string_view* out_value,
                                             neug_error** out_error);
/* Return the original JSON bytes of a NODE, RELATIONSHIP or PATH cell. */
NEUG_C_API neug_status neug_value_get_graph_json(const neug_value_view* value,
                                                 neug_string_view* out_json,
                                                 neug_error** out_error);
/* Format a DATE using NeuG's date formatter. */
NEUG_C_API neug_status neug_value_format_date(const neug_value_view* value,
                                              neug_string** out_date,
                                              neug_error** out_error);
NEUG_C_API neug_status neug_value_size(const neug_value_view* value,
                                       uint64_t* out_size,
                                       neug_error** out_error);
/* size/child inspect lists, tuples, structs and objects; indexes are
 * zero-based. Use field_name with child to enumerate named struct and object
 * fields, including graph values. field_name returns an empty view for tuple
 * fields; lists have no field names and are rejected.
 *
 * Graph fields include metadata and properties:
 * - NODE: _ID (integer), _LABEL (string), followed by properties.
 * - RELATIONSHIP: _ID, _LABEL, _SRC_ID, _DST_ID, followed by properties.
 * - PATH: nodes (list), rels (list), length (integer).
 *
 * Path list elements have OBJECT type and the same node/relationship fields.
 * Internal IDs are not durable business keys. Graph property values follow
 * the core's JSON representation (e.g. date/time properties are strings).
 */
NEUG_C_API neug_status neug_value_child(const neug_value_view* value,
                                        uint64_t index,
                                        neug_value_view* out_child,
                                        neug_error** out_error);
NEUG_C_API neug_status neug_value_field_name(const neug_value_view* value,
                                             uint64_t index,
                                             neug_string_view* out_name,
                                             neug_error** out_error);

#ifdef __cplusplus
}
#endif
#endif
