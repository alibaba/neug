
file(GLOB GS_TEST_FILES RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_SOURCE_DIR}/*.cc")

include_directories(${CMAKE_CURRENT_BINARY_DIR}/../../src/compiler)

set(NEUG_LIBRARIES neug)

set(BRPC_WITH_GLOG 1)

add_neug_test(test_extension test_extension.cc)
target_compile_definitions(test_extension PRIVATE
    NEUG_LITE=$<BOOL:${NEUG_LITE}>)

# Schema tests
add_neug_test(schema_test schema_test.cc)

# Logical delete tests
add_neug_test(logical_delete_test logical_delete_test.cc)

add_neug_test(test_indexer test_indexer.cc)
add_neug_test(test_uuid test_uuid.cc)
add_neug_test(test_parallel_utils test_parallel_utils.cc)
target_include_directories(test_parallel_utils PRIVATE
    ${CMAKE_SOURCE_DIR}/extension/gds/include)

add_neug_test(test_mmap_container test_mmap_container.cc)

add_neug_test(test_connection test_connection.cc)

add_neug_test(test_query_result test_query_result.cc)

add_neug_test(test_query_result_list test_query_result_list.cc)

add_neug_test(test_column test_column.cc)

add_neug_test(test_explain_profile test_explain_profile.cpp)

if (BUILD_HTTP_SERVER)
    add_neug_test(test_service_http test_service_http.cc)
    set_tests_properties(test_service_http PROPERTIES TIMEOUT 60)
    if (WIN32)
        # test_http_server drives the BRPC channel and test_db_svc links
        # brpc/bthread; on Windows the httplib transport is exercised by
        # httplib_load_client instead. That tool is a manual load client
        # requiring <uri> <thread_num> <request_num> arguments and a running
        # server, so it is built for manual runs but not registered with
        # CTest (an argumentless ctest invocation would just exit -1).
        add_executable(httplib_load_client httplib_load_client.cc)
        # TODO: Restore this internal-API client after completing DLL exports.
        set_target_properties(httplib_load_client PROPERTIES EXCLUDE_FROM_ALL TRUE)
        target_link_libraries(httplib_load_client PUBLIC
            neug ${ARROW_LIB} ${OPENSSL_LIBRARIES} ${CRYPTO_LIB})
    else()
        # Compile httplib into a separate executable so Unix CI exercises the
        # native control worker as well as BRPC. The default transport factory
        # remains in the production platform-specific source set.
        add_neug_test(test_service_httplib test_service_http.cc
            ../../src/server/httplib_transport.cc TEST_PREFIX "Httplib.")
        target_compile_definitions(test_service_httplib PRIVATE NEUG_TEST_HTTPLIB)
        set_tests_properties(test_service_httplib PROPERTIES TIMEOUT 60)
        add_neug_test(test_http_server test_http_server.cc)
        add_neug_test(test_db_svc test_db_svc.cc)
    endif()
    add_neug_test(test_array_service test_array_service.cc)
endif()
