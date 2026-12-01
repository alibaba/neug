# NeuG Node.js Bindings - CMake Build Configuration
#
# Build with the root project (-DBUILD_NODEJS=ON) or independently against
# an installed C SDK (-DNEUG_C_SDK_DIR=/path/to/sdk).
cmake_minimum_required(VERSION 3.16)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(neug_node_sdk LANGUAGES CXX)
  set(NEUG_C_SDK_DIR "" CACHE PATH "Path to the NeuG C SDK")
  if(NOT NEUG_C_SDK_DIR)
    message(FATAL_ERROR "Set NEUG_C_SDK_DIR to the extracted or installed NeuG C SDK.")
  endif()
  # Re-resolve the artifacts if an existing build is pointed at another SDK.
  unset(NEUG_C_INCLUDE_DIR CACHE)
  unset(NEUG_C_LIBRARY CACHE)
  unset(NEUG_C_RUNTIME CACHE)
  find_path(NEUG_C_INCLUDE_DIR neug/c/neug.h
    PATHS "${NEUG_C_SDK_DIR}/include" NO_DEFAULT_PATH)
  find_library(NEUG_C_LIBRARY NAMES neug
    PATHS "${NEUG_C_SDK_DIR}/lib" NO_DEFAULT_PATH)
  if(NOT NEUG_C_INCLUDE_DIR OR NOT NEUG_C_LIBRARY)
    message(FATAL_ERROR "Cannot find the NeuG C header and link library in NEUG_C_SDK_DIR.")
  endif()
  if(WIN32)
    find_file(NEUG_C_RUNTIME NAMES neug.dll
      PATHS "${NEUG_C_SDK_DIR}/bin" NO_DEFAULT_PATH)
    if(NOT NEUG_C_RUNTIME)
      message(FATAL_ERROR "Cannot find neug.dll in NEUG_C_SDK_DIR/bin.")
    endif()
  else()
    set(NEUG_C_RUNTIME "${NEUG_C_LIBRARY}")
  endif()

  include(CMakePushCheckState)
  include(CheckCXXSymbolExists)
  cmake_push_check_state(RESET)
  set(CMAKE_REQUIRED_INCLUDES "${NEUG_C_INCLUDE_DIR}")
  set(CMAKE_REQUIRED_LIBRARIES "${NEUG_C_LIBRARY}")
  unset(NEUG_C_SDK_HAS_CLOSE_WITHOUT_CHECKPOINT CACHE)
  check_cxx_symbol_exists(neug_db_close_without_checkpoint "neug/c/neug.h"
    NEUG_C_SDK_HAS_CLOSE_WITHOUT_CHECKPOINT)
  cmake_pop_check_state()
  if(NOT NEUG_C_SDK_HAS_CLOSE_WITHOUT_CHECKPOINT)
    message(FATAL_ERROR "The NeuG C SDK predates the C API required by this addon. Use the SDK from the same NeuG source revision.")
  endif()
else()
  set(NEUG_C_INCLUDE_DIR "${PROJECT_SOURCE_DIR}/include")
  set(NEUG_C_LIBRARY "$<TARGET_LINKER_FILE:neug>")
  set(NEUG_C_RUNTIME "$<TARGET_FILE:neug>")
endif()

# Find Node.js headers by querying the node executable for its install prefix
find_program(NODE_EXECUTABLE NAMES node nodejs)
if (NOT NODE_EXECUTABLE)
  message(FATAL_ERROR "Cannot find Node.js executable. Please install Node.js or set PATH.")
endif()

execute_process(
  COMMAND ${NODE_EXECUTABLE} -p "require('path').resolve(process.execPath, '..', '..', 'include', 'node')"
  OUTPUT_VARIABLE NODE_INCLUDE_HINT
  OUTPUT_STRIP_TRAILING_WHITESPACE
  ERROR_QUIET
)

find_path(NODE_INCLUDE_DIR node_api.h
  HINTS ${NODE_INCLUDE_HINT} /usr/include/node /usr/local/include/node
  PATH_SUFFIXES node
)
if (NOT NODE_INCLUDE_DIR)
  message(FATAL_ERROR "Cannot find Node.js headers (node_api.h). Hint path: ${NODE_INCLUDE_HINT}")
endif()

# Find node-addon-api include path (if installed via npm)
execute_process(
  COMMAND ${NODE_EXECUTABLE} -p "require('node-addon-api').include"
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  OUTPUT_VARIABLE NODE_ADDON_API_DIR
  OUTPUT_STRIP_TRAILING_WHITESPACE
  ERROR_QUIET
)
string(REPLACE "\"" "" NODE_ADDON_API_DIR ${NODE_ADDON_API_DIR})
if(NOT EXISTS "${NODE_ADDON_API_DIR}/napi.h")
  message(FATAL_ERROR "Cannot find node-addon-api. Run npm ci in ${CMAKE_CURRENT_SOURCE_DIR}.")
endif()

# The addon only links the SDK shared library and the Node.js runtime.
find_package(Threads REQUIRED)
set(CMAKE_INTERPROCEDURAL_OPTIMIZATION FALSE)

add_library(neug_node_bind MODULE
  src/neug_binding.cc
  src/node_connection.cc
  src/node_database.cc
  src/node_query_request.cc
  src/node_query_result.cc
)
set_target_properties(neug_node_bind PROPERTIES
  PREFIX ""
  SUFFIX ".node"
  CXX_STANDARD 17
  CXX_STANDARD_REQUIRED YES
)

target_include_directories(neug_node_bind PRIVATE
  ${NODE_INCLUDE_DIR}
  ${NODE_ADDON_API_DIR}
  ${NEUG_C_INCLUDE_DIR}
)

if(TARGET neug)
  add_dependencies(neug_node_bind neug)
endif()
target_link_libraries(neug_node_bind PRIVATE "${NEUG_C_LIBRARY}" Threads::Threads)

if (WIN32)
  target_sources(neug_node_bind PRIVATE src/win_delay_load_hook.cc)
  set(NODE_IMPORT_LIB "" CACHE FILEPATH
    "Path to the host import library (node.lib; use Electron's for Electron builds)")
  if (NOT NODE_IMPORT_LIB OR NOT EXISTS "${NODE_IMPORT_LIB}")
    message(FATAL_ERROR
      "Cannot find the Node.js import library. Set NODE_IMPORT_LIB to node.lib.")
  endif()

  target_link_libraries(neug_node_bind PRIVATE
    "${NODE_IMPORT_LIB}"
    delayimp
  )
  # Resolve Node-API imports through the running host (node.exe or Electron).
  # The hook in src/win_delay_load_hook.cc must be linked into this .node,
  # rather than neug.dll, to intercept its delayed node.exe imports.
  target_link_options(neug_node_bind PRIVATE "/DELAYLOAD:node.exe")
endif()

target_compile_definitions(neug_node_bind PRIVATE
  NAPI_VERSION=8
  NODE_ADDON_API_DISABLE_DEPRECATED
  BUILDING_NODE_EXTENSION
)

# macOS: allow undefined symbols (Node.js resolves them at runtime)
if (APPLE)
  set_target_properties(neug_node_bind PROPERTIES
    LINK_FLAGS "-undefined dynamic_lookup"
  )
endif()

# Set RPATH so neug_node_bind.node can find libneug.so / libneug.dylib
# in the same directory (build/Release/<platform>/). Package builds retain
# CMake's build-tree RPATHs until dependencies are bundled. Those paths identify
# the exact libraries selected by the linker; the platform bundle step copies them
# into the package and replaces non-portable RPATHs before npm pack runs.
if(APPLE)
  set(_neug_node_rpath "@loader_path")
elseif(NOT WIN32)
  set(_neug_node_rpath "$ORIGIN")
endif()

if(NOT WIN32)
  set_target_properties(neug_node_bind PROPERTIES
    BUILD_RPATH "${_neug_node_rpath}"
    INSTALL_RPATH "${_neug_node_rpath}"
    BUILD_WITH_INSTALL_RPATH FALSE
  )
  if(TARGET neug)
    set_property(TARGET neug APPEND PROPERTY BUILD_RPATH "${_neug_node_rpath}")
  endif()
else()
  # Windows has no RPATH. Keep neug.dll beside the addon so the loader can find it.
  add_custom_command(TARGET neug_node_bind POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_if_different
            "${NEUG_C_RUNTIME}" $<TARGET_FILE_DIR:neug_node_bind>)
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  install(TARGETS neug_node_bind LIBRARY DESTINATION . RUNTIME DESTINATION .)
  install(FILES "${NEUG_C_RUNTIME}" DESTINATION .)
endif()
