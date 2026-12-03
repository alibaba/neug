# Collect source files
file(GLOB GDS_EXTENSION_OBJECT_FILES
    "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/impl/*.cc"
    "${CMAKE_CURRENT_SOURCE_DIR}/src/utils/*.cc")
build_embeddable_extension(gds ${Protobuf_LIBRARIES})

# Set include directories
target_include_directories(neug_gds_extension PRIVATE
    ${CMAKE_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_BINARY_DIR})
