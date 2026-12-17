# There seems to be a circle dependency between graph_db, runtime_common and runtime_execute
# So currently we just add all the source files to the graph_db library
file(GLOB_RECURSE EXECUTION_SRC_FILES "${CMAKE_CURRENT_SOURCE_DIR}/common/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/execute/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/utils/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/extension/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/expression/*.cc")

foreach(ext IN LISTS NEUG_LINKED_EXTENSIONS)
    string(TOUPPER "${ext}" ext_upper)
    set_property(SOURCE extension/extension.cc APPEND PROPERTY COMPILE_DEFINITIONS "NEUG_BUILTIN_${ext_upper}")
    set_property(SOURCE extension/extension.cc APPEND PROPERTY INCLUDE_DIRECTORIES "${PROJECT_SOURCE_DIR}/extension/${ext}/include")
endforeach()

add_library(neug_execution OBJECT ${EXECUTION_SRC_FILES})
target_compile_definitions(neug_execution PRIVATE
    NEUG_LITE=$<BOOL:${NEUG_LITE}>)
add_dependencies(neug_execution neug_proto)
if(MSVC)
    target_compile_options(neug_execution PRIVATE /bigobj)
endif()
set(ALL_OBJECT_FILES ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:neug_execution> PARENT_SCOPE)
target_include_directories(neug_execution PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>)
target_include_directories(neug_execution SYSTEM PRIVATE
    ${CMAKE_SOURCE_DIR}/third_party/utf8proc/include)
