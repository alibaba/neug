# Collect source files
set(PARQUET_EXTENSION_SOURCES
    "${CMAKE_CURRENT_SOURCE_DIR}/src/parquet_extension.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/parquet_export_function.cc")

set(PARQUET_EXTENSION_OBJECT_FILES ${PARQUET_EXTENSION_SOURCES})

# Use the extension build system (should be called before add_subdirectory(test))
build_extension_lib("parquet")

# Set include directories
target_include_directories(neug_parquet_extension PRIVATE
    ${CMAKE_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_SOURCE_DIR}/third_party/rapidjson/include)

# Follow the same submodule + adjacent patch convention as cppjieba.
# Keep upstream options local to this function and use its native target.
function(build_carquet_as_third_party)
    set(_carquet_source "${CMAKE_SOURCE_DIR}/third_party/carquet")
    set(_carquet_patch "${CMAKE_SOURCE_DIR}/third_party/carquet.patch")
    if(NOT EXISTS "${_carquet_source}/CMakeLists.txt")
        message(FATAL_ERROR
            "Carquet submodule is missing. Run: git submodule update --init "
            "--recursive third_party/carquet")
    endif()
    # Recheck after a patch edit or a checkout that restores the source.
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
        "${_carquet_patch}"
        "${_carquet_source}/include/carquet/carquet.h"
        "${_carquet_source}/src/reader/file_reader.c"
        "${_carquet_source}/src/reader/arrow_c_export.c"
        "${_carquet_source}/src/reader/arrow_c_read.c"
        "${_carquet_source}/src/reader/arrow_schema_read.c"
        "${_carquet_source}/src/thrift/parquet_types.h"
        "${_carquet_source}/src/reader/page_reader.c"
        "${_carquet_source}/src/reader/reader_internal.h"
        "${_carquet_source}/src/writer/file_writer.c"
        "${_carquet_source}/src/writer/page_writer.c"
        "${_carquet_source}/src/writer/row_group_writer.c")
    # Apply carquet.patch via the shared helper (same convention as
    # fts/cppjieba) instead of a bare `git apply`. Inside a submodule the
    # helper runs `git apply --ignore-whitespace`, which tolerates sources
    # checked out with CRLF on Windows runners: core.autocrlf=true leaves
    # carquet.h & co. CRLF, so a bare `git apply` fails with "patch does not
    # apply". It also verifies carquet.patch has LF endings and surfaces the
    # captured git output on failure instead of hiding it.
    include(${CMAKE_SOURCE_DIR}/cmake/NeugPatchUtils.cmake)
    _neug_apply_patch(
        "${_carquet_source}"
        "${_carquet_patch}"
        "carquet.patch")

    if(NEUG_PACKAGE_BUILD)
        # Wheels and other distributable artifacts must not depend on codec
        # development packages installed on the build host. Let Carquet fetch
        # and statically link its pinned zstd, zlib and lz4 versions.
        set(CARQUET_BUNDLE_DEPS ON)
    else()
        # Resolve system codecs without requiring pkg-config or .pc files.
        # Absolute library paths also remain valid across reconfiguration.
        foreach(_codec IN ITEMS ZSTD LZ4)
            string(TOLOWER "${_codec}" _codec_name)
            find_path(NEUG_CARQUET_${_codec}_INCLUDE_DIR
                NAMES "${_codec_name}.h")
            find_library(NEUG_CARQUET_${_codec}_LIBRARY
                NAMES "${_codec_name}")
            if(NOT NEUG_CARQUET_${_codec}_INCLUDE_DIR OR
                    NOT NEUG_CARQUET_${_codec}_LIBRARY)
                message(FATAL_ERROR
                    "Carquet requires the ${_codec_name} development library. "
                    "Run scripts/install_deps.sh or set CMAKE_PREFIX_PATH.")
            endif()
            set(${_codec}_FOUND TRUE)
            set(${_codec}_INCLUDE_DIRS
                "${NEUG_CARQUET_${_codec}_INCLUDE_DIR}")
            set(${_codec}_LIBRARIES
                "${NEUG_CARQUET_${_codec}_LIBRARY}")
            # Ignore discovery results inherited from the parent or its cache.
            set(${_codec_name}_FOUND FALSE)
            set(CMAKE_DISABLE_FIND_PACKAGE_${_codec_name} TRUE)
        endforeach()
        set(PkgConfig_FOUND FALSE)
        set(CMAKE_DISABLE_FIND_PACKAGE_PkgConfig TRUE)
        find_package(ZLIB REQUIRED)
        set(CARQUET_BUNDLE_DEPS OFF)
    endif()
    foreach(_option IN ITEMS BUILD_DEV BUILD_TESTS BUILD_EXAMPLES
            BUILD_BENCHMARKS BUILD_ARROW_CPP_BENCHMARK BUILD_INTEROP
            BUILD_CLI BUILD_SHARED BUILD_FUZZ BUILD_DOCS NATIVE_ARCH)
        set(CARQUET_${_option} OFF)
    endforeach()
    set(CMAKE_DISABLE_FIND_PACKAGE_OpenMP TRUE)
    # Carquet and any bundled static codec archives are linked into the
    # extension shared library.
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
    add_subdirectory("${_carquet_source}"
        "${CMAKE_BINARY_DIR}/third_party/carquet" EXCLUDE_FROM_ALL)
    set_target_properties(carquet PROPERTIES
        POSITION_INDEPENDENT_CODE ON COMPILE_WARNING_AS_ERROR OFF)
    # NeuG's warning-as-error policy does not apply to upstream C sources.
    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(carquet PRIVATE -Wno-error)
    elseif(MSVC)
        target_compile_options(carquet PRIVATE /WX-)
    endif()
    add_library(neug::carquet ALIAS carquet)
endfunction()
build_carquet_as_third_party()

add_library(neug_parquet_carquet_impl STATIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/chunk_supplier.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/column_converter.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/nested_converter.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/row_group_pruner.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/scan.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/schema_converter.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/sniffer.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/input_adapter.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/output_adapter.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/export_writer.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/src/carquet/c_data_writer.cc)
set_target_properties(neug_parquet_carquet_impl PROPERTIES
    POSITION_INDEPENDENT_CODE ON)
target_include_directories(neug_parquet_carquet_impl PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_BINARY_DIR})
# The helper compiles NeuG public types too, so it must inherit the core's
# allocator definitions rather than relying on the final extension's link.
target_link_libraries(neug_parquet_carquet_impl PUBLIC neug::carquet neug)
# Stream interfaces include headers generated by neug_proto.
add_dependencies(neug_parquet_carquet_impl neug_proto)

target_link_libraries(neug_parquet_extension PRIVATE
    neug_parquet_carquet_impl
    neug
    ${Protobuf_LIBRARIES})

# Build tests by compiling extension sources directly (no link to
# neug_parquet_extension).
if(BUILD_TEST)
    add_executable(parquet_carquet_test
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_chunk_supplier_test.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_scan_test.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_golden_compatibility_test.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_input_adapter_test.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_output_adapter_test.cc)
    target_compile_definitions(parquet_carquet_test PRIVATE
        NEUG_PARQUET_DATASET_DIR="${CMAKE_SOURCE_DIR}/example_dataset"
        NEUG_PARQUET_GOLDEN_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures")
    target_link_libraries(parquet_carquet_test PRIVATE
        neug::GTest
        neug_parquet_carquet_impl
        neug
        ${GLOG_LIBRARIES}
        ${Protobuf_LIBRARIES})
    add_test(NAME parquet_carquet_test COMMAND parquet_carquet_test)

    # C++ checks writer errors/lifetime and generates files for Python interop tests.
    add_executable(parquet_carquet_export_test
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_export_writer_test.cc)
    target_link_libraries(parquet_carquet_export_test PRIVATE
        neug::GTest neug_parquet_carquet_impl neug
        ${GLOG_LIBRARIES} ${Protobuf_LIBRARIES})
    add_test(NAME parquet_carquet_export_test COMMAND parquet_carquet_export_test)

    add_executable(parquet_carquet_smoke_test
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_smoke_test.c)
    target_link_libraries(parquet_carquet_smoke_test PRIVATE neug::carquet)
    add_test(NAME parquet_carquet_smoke_test COMMAND parquet_carquet_smoke_test)

    add_executable(parquet_carquet_multibatch_test
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_multibatch_test.c)
    target_link_libraries(parquet_carquet_multibatch_test PRIVATE neug::carquet)
    add_test(NAME parquet_carquet_multibatch_test COMMAND parquet_carquet_multibatch_test)

    add_executable(parquet_carquet_capabilities_test
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/carquet_capabilities_test.c)
    target_link_libraries(parquet_carquet_capabilities_test PRIVATE neug::carquet)
    add_test(NAME parquet_carquet_capabilities_test COMMAND parquet_carquet_capabilities_test)

endif()
