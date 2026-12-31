message(STATUS "=== Building extensions: ${BUILD_EXTENSIONS} ===")

include("${CMAKE_SOURCE_DIR}/cmake/neug_extension.cmake")

if(NEUG_EXTENSION_CONFIGS)
    foreach(_ext_config IN LISTS NEUG_EXTENSION_CONFIGS)
        if(NOT IS_ABSOLUTE "${_ext_config}")
            # Relative paths are resolved from the NeuG source tree root.
            get_filename_component(_ext_config "${_ext_config}" ABSOLUTE
                BASE_DIR "${CMAKE_SOURCE_DIR}")
        endif()
        if(NOT EXISTS "${_ext_config}")
            message(FATAL_ERROR "NEUG_EXTENSION_CONFIGS entry does not exist: ${_ext_config}")
        endif()
        include("${_ext_config}")
    endforeach()
endif()

function(set_extension_properties target_name output_name extension_name)
    # Determine output directory based on build context
    # If CMAKE_LIBRARY_OUTPUT_DIRECTORY is set (Python build), use it directly like neug
    # Otherwise, output to build/extension/ (standalone build)
    if(DEFINED CMAKE_LIBRARY_OUTPUT_DIRECTORY AND CMAKE_LIBRARY_OUTPUT_DIRECTORY)
        get_filename_component(lib_output_dir "${CMAKE_LIBRARY_OUTPUT_DIRECTORY}" ABSOLUTE)
        set(output_dir "${lib_output_dir}")
        message(STATUS "Extension ${extension_name} output directory (Python build): ${output_dir}")
    else()
        get_filename_component(binary_dir "${CMAKE_BINARY_DIR}" ABSOLUTE)
        set(output_dir "${binary_dir}")
        message(STATUS "Extension ${extension_name} output directory (standalone): ${output_dir}")
    endif()
    
    set(extension_dir "${output_dir}/${NEUG_EXTENSION_DIR}/${extension_name}")
    file(MAKE_DIRECTORY "${extension_dir}")
    message(STATUS "Setting LIBRARY_OUTPUT_DIRECTORY for ${target_name} to: ${extension_dir}")
    if(WIN32)
        # A Windows DLL is a runtime artifact: LIBRARY_OUTPUT_DIRECTORY does
        # not apply to it, so route both the DLL (RUNTIME) and its import
        # library (ARCHIVE) into the same extension directory. There is no
        # RPATH on Windows; imports resolve via the default DLL search order
        # (already-loaded modules first, then the DLL's own directory and
        # PATH), so keep libneug.dll discoverable there. The cross-platform
        # versioned directory is shared so Python/Node
        # bindings can locate extensions uniformly.
        set_target_properties(${target_name}
                PROPERTIES
                RUNTIME_OUTPUT_DIRECTORY "${extension_dir}"
                ARCHIVE_OUTPUT_DIRECTORY "${extension_dir}"
                OUTPUT_NAME ${output_name}
                PREFIX "lib"
                SUFFIX "${NEUG_EXTENSION_SUFFIX}"
        )
        return()
    endif()
    # macOS dyld uses @loader_path, Linux uses $ORIGIN. Multiple paths: semicolon-separated.
    if(APPLE)
        set(_ext_rpath 
            "@loader_path/../../../neug/.dylibs"
            "@loader_path/../../.."
            "@loader_path")
        # Keep the build-time dependency discoverable by delocate. During wheel
        # repair delocate copies mimalloc into neug/.dylibs, rewrites the load
        # command, and removes this absolute build RPATH.
        if(WITH_MIMALLOC AND TARGET mimalloc)
            list(APPEND _ext_rpath "$<TARGET_FILE_DIR:mimalloc>")
        endif()
    else()
        set(_ext_rpath "$ORIGIN/../../..")
    endif()
    set_target_properties(${target_name}
            PROPERTIES
            LIBRARY_OUTPUT_DIRECTORY "${extension_dir}"
            OUTPUT_NAME ${output_name}
            PREFIX "lib"
            SUFFIX "${NEUG_EXTENSION_SUFFIX}"
            BUILD_WITH_INSTALL_RPATH true
            INSTALL_RPATH "${_ext_rpath}"
    )
endfunction()

function(build_extension_lib ext_name)
    string(TOUPPER "${ext_name}" ext_name_upper_case)
    set(var_name "${ext_name_upper_case}_EXTENSION_OBJECT_FILES")
    
    if(NOT ${var_name})
        message(FATAL_ERROR "No sources found for extension ${ext_name}. Variable ${var_name} is empty or not set.")
    endif()
    
    add_library(neug_${ext_name}_extension
            SHARED
            ${${var_name}})
    if(ENABLE_GCOV)
        target_compile_options(neug_${ext_name}_extension PRIVATE --coverage)
        target_link_options(neug_${ext_name}_extension PRIVATE --coverage)
    endif()
    SET(EXTENSION_LIB_NAME "${ext_name}" PARENT_SCOPE)
    SET(EXTENSION_LIB_NAME "${ext_name}")
    set_extension_properties(neug_${EXTENSION_LIB_NAME}_extension ${EXTENSION_LIB_NAME} ${ext_name})

    if(APPLE)
        # Extensions inherit NeuG's public link dependencies. Drop the ones
        # they do not actually use (notably OpenSSL for fts/vector_search), so
        # a downloaded extension does not require libraries absent from the
        # already-published core wheel.
        target_link_options(neug_${EXTENSION_LIB_NAME}_extension PRIVATE
            "LINKER:-dead_strip_dylibs")
    endif()
endfunction()

# Object libraries retain extension module initializers in libneug, including
# the FTS index factory used to reopen checkpoints.
function(build_embeddable_extension ext_name)
    set(target neug_${ext_name}_extension)
    if(ext_name IN_LIST NEUG_LINKED_EXTENSIONS)
        string(TOUPPER "${ext_name}" ext_upper)
        add_library(${target} OBJECT ${${ext_upper}_EXTENSION_OBJECT_FILES})
        add_dependencies(${target} neug_proto)
        target_include_directories(${target} PRIVATE ${CMAKE_BINARY_DIR}/src/compiler)
        target_compile_definitions(${target} PRIVATE NEUG_STATIC_EXTENSION)
        target_link_libraries(${target} PUBLIC ${ARGN})
        target_link_libraries(neug PRIVATE ${target})
    else()
        build_extension_lib("${ext_name}")
        target_link_libraries(${target} PRIVATE neug ${ARGN})
    endif()
endfunction()

# Build test executable by compiling extension sources directly (no link to
# neug_<ext>_extension .so). Call from extension's CMakeLists after building
# the extension lib and setting <EXT>_EXTENSION_OBJECT_FILES.
#
# add_extension_test(
#   NAME <ext_name>
#   TEST_SRCS <test.cpp> ...
#   [EXTRA_INCLUDE_DIRS <dir> ...]
#   [EXTRA_LINK_LIBS <lib> ...]
# )
function(add_extension_test)
    set(options "")
    set(oneValueArgs NAME)
    set(multiValueArgs TEST_SRCS EXTRA_INCLUDE_DIRS EXTRA_LINK_LIBS)
    cmake_parse_arguments(ARG "${options}" "${oneValueArgs}" "${multiValueArgs}" ${ARGN})
    if(NOT ARG_NAME)
        message(FATAL_ERROR "add_extension_test: NAME is required")
    endif()
    if(NOT BUILD_TEST)
        return()
    endif()
    string(TOUPPER "${ARG_NAME}" _ext_upper)
    set(_sources_var "${_ext_upper}_EXTENSION_OBJECT_FILES")
    if(NOT ${_sources_var})
        message(FATAL_ERROR "add_extension_test: ${_sources_var} is not set. Set it in the extension CMakeLists before calling add_extension_test.")
    endif()
    set(_test_name ${ARG_NAME}_extension_test)
    add_executable(${_test_name}
        ${ARG_TEST_SRCS}
        ${${_sources_var}})
    target_include_directories(${_test_name} PRIVATE
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_BINARY_DIR})
    if(ARG_EXTRA_INCLUDE_DIRS)
        target_include_directories(${_test_name} SYSTEM PRIVATE ${ARG_EXTRA_INCLUDE_DIRS})
    endif()
    target_link_libraries(${_test_name} PUBLIC
        neug::GTest
        neug
        ${GLOG_LIBRARIES}
        ${Protobuf_LIBRARIES}
        ${ARG_EXTRA_LINK_LIBS}
        ${OPENSSL_LIBRARIES}
        ${CRYPTO_LIB})
    if(ENABLE_GCOV)
        target_compile_options(${_test_name} PRIVATE --coverage)
        target_link_options(${_test_name} PRIVATE --coverage)
    endif()
    include(GoogleTest)
    add_test(NAME ${_test_name} COMMAND ${_test_name})
    gtest_add_tests(TARGET ${_test_name} TEST_LIST ${_test_name}_tests)
endfunction()

function(add_extension_if_enabled extension)
    if(extension STREQUAL "")
        return()
    endif()
    if ("${extension}" IN_LIST BUILD_EXTENSIONS)
        message(STATUS "Adding extension: ${extension}")
        if("${extension}" IN_LIST NEUG_BUILTIN_EXTENSIONS)
            add_subdirectory("${extension}")
            set(_extension_binary_dir "${CMAKE_CURRENT_BINARY_DIR}/${extension}")
        elseif(DEFINED NEUG_EXTENSION_${extension}_SOURCE_DIR)
            add_subdirectory(
                "${NEUG_EXTENSION_${extension}_SOURCE_DIR}"
                "${CMAKE_BINARY_DIR}/external_extension/${extension}")
            set(_extension_binary_dir "${CMAKE_BINARY_DIR}/external_extension/${extension}")
        else()
            message(FATAL_ERROR
                "Extension '${extension}' is not built-in and was not registered "
                "via neug_extension_load() in NEUG_EXTENSION_CONFIGS")
        endif()
        # Directory labels cover all registered tests, including tests added in
        # subdirectories, without maintaining a second list of test names in CI.
        set_property(DIRECTORY "${_extension_binary_dir}" APPEND PROPERTY
            LABELS "extension_${extension}")
    endif()
endfunction()

foreach(_requested_extension IN LISTS BUILD_EXTENSIONS)
    add_extension_if_enabled("${_requested_extension}")
endforeach()

message(STATUS "=== Extension configuration complete ===")
