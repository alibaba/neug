/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include "result_reader.h"

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include "neug/utils/bolt_utils.h"

using namespace neug::capi;

neug_status neug_result_from_bytes(neug_string_view bytes, neug_result** output,
                                   neug_error** error) {
  return Guard(error, [&] {
    NewOutput(output);
    const auto data = Text(bytes);
    auto response = std::make_shared<neug::QueryResponse>();
    Require(response->ParseFromString(data), "Invalid serialized QueryResponse",
            NEUG_ERROR_BAD_ENCODING);
    ValidateSerializedResult(*response);
    auto result = std::make_unique<neug_result>();
    result->response = std::move(response);
    *output = result.release();
  });
}

neug_status neug_result_get_bolt_response(const neug_result* result,
                                          neug_string** output,
                                          neug_error** error) {
  return Guard(error, [&] {
    NewOutput(output);
    const auto& response = Response(result);
    const auto& names = response.schema().name();
    try {
      *output = new neug_string{neug::results_to_bolt_response(
          response, {names.begin(), names.end()})};
    } catch (const std::domain_error& e) {
      throw Error(NEUG_ERROR_BAD_ENCODING, e.what());
    }
  });
}

neug_status neug_result_get_profile_metrics(const neug_result* result,
                                            neug_string** output,
                                            neug_error** error) {
  return Guard(error, [&] {
    NewOutput(output);
    const auto& response = Response(result);
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    writer.StartObject();
    if (response.has_profile_result()) {
      const auto& profile = response.profile_result();
      writer.Key("total_elapsed_ms");
      Require(writer.Double(profile.total_elapsed_ms()),
              "Invalid total profile time", NEUG_ERROR_BAD_ENCODING);
      writer.Key("total_output_rows");
      writer.Uint64(profile.total_output_rows());
      writer.Key("operators");
      writer.StartArray();
      for (const auto& op : profile.operators()) {
        writer.StartObject();
        writer.Key("operator_id");
        writer.Int64(op.operator_id());
        writer.Key("parent_id");
        writer.Int64(op.parent_id());
        writer.Key("operator_name");
        writer.String(op.operator_name());
        writer.Key("elapsed_ms");
        Require(writer.Double(op.elapsed_ms()), "Invalid operator profile time",
                NEUG_ERROR_BAD_ENCODING);
        writer.Key("output_rows");
        writer.Uint64(op.output_rows());
        writer.Key("child_ids");
        writer.StartArray();
        for (auto id : op.child_ids()) {
          writer.Int64(id);
        }
        writer.EndArray();
        writer.EndObject();
      }
      writer.EndArray();
    }
    writer.EndObject();
    *output = new neug_string{{buffer.GetString(), buffer.GetSize()}};
  });
}

void neug_result_destroy(neug_result** result) {
  if (result) {
    delete *result;
    *result = nullptr;
  }
}
neug_status neug_result_row_count(const neug_result* result, uint64_t* output,
                                  neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    out = Response(result).row_count();
  });
}
neug_status neug_result_column_count(const neug_result* result,
                                     uint64_t* output, neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    out = Response(result).arrays_size();
  });
}
neug_status neug_result_column_name(const neug_result* result, uint64_t column,
                                    neug_string_view* output,
                                    neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    const auto& response = Response(result);
    Require(column < static_cast<uint64_t>(response.schema().name_size()),
            "Column index out of range", NEUG_ERROR_INDEX);
    out = View(response.schema().name(column));
  });
}
neug_status neug_result_column_type(const neug_result* result, uint64_t column,
                                    neug_type* output, neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    const auto& response = Response(result);
    Require(column < static_cast<uint64_t>(response.arrays_size()),
            "Column index out of range", NEUG_ERROR_INDEX);
    out = Type({result, &response.arrays(column), 0, 1});
  });
}
neug_status neug_result_get_value(const neug_result* result, uint64_t row,
                                  uint64_t column, neug_value_view* output,
                                  neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    out = Cell(result, row, column);
  });
}
