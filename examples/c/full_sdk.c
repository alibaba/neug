/* Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include <stdio.h>
#include <string.h>

#include <neug/c/neug.h>

static neug_string_view text(const char* value) {
  neug_string_view view = {value, strlen(value)};
  return view;
}

int main(int argc, char** argv) {
  neug_database* db = NULL;
  neug_connection* connection = NULL;
  neug_result* result = NULL;
  neug_error* error = NULL;
  neug_db_options options;
  neug_string_view no_parameters = {NULL, 0};
  int success = 0;

#define CHECK(call)        \
  do {                     \
    if ((call) != NEUG_OK) \
      goto cleanup;        \
  } while (0)

  neug_db_options_init(&options);
  CHECK(neug_db_open(&options, &db, &error));
  CHECK(neug_db_connect(db, &connection, &error));
  for (int i = 1; i < argc; ++i) {
    char query[256];
    int length = snprintf(query, sizeof(query), "LOAD EXTENSION %s", argv[i]);
    if (length < 0 || (size_t) length >= sizeof(query))
      goto cleanup;
    CHECK(neug_query(connection, text(query), no_parameters, &result, &error));
    neug_result_destroy(&result);
    printf("Loaded %s\n", argv[i]);
  }
  CHECK(
      neug_query(connection, text("RETURN 1"), no_parameters, &result, &error));
  uint64_t rows = 0;
  CHECK(neug_result_row_count(result, &rows, &error));
  if (rows != 1)
    goto cleanup;
  success = 1;

cleanup:
  if (error) {
    neug_string_view message = neug_error_message(error);
    fwrite(message.data, 1, message.size, stderr);
    fputc('\n', stderr);
  }
  neug_error_destroy(&error);
  neug_result_destroy(&result);
  if (connection && neug_connection_destroy(&connection, &error) != NEUG_OK)
    success = 0;
  if (db && neug_db_close(db, &error) != NEUG_OK)
    success = 0;
  if (db && neug_db_destroy(&db, &error) != NEUG_OK)
    success = 0;
  neug_error_destroy(&error);
  return success ? 0 : 1;
}
