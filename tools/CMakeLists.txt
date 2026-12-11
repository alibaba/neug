if (BUILD_PYTHON)
    add_subdirectory(python_bind)
endif()

if (BUILD_NODEJS)
    set(NEUG_NODEJS_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/nodejs_bind" CACHE PATH
        "Path to the neug-ai/neug-nodejs checkout")
    if (NOT EXISTS "${NEUG_NODEJS_SOURCE_DIR}/CMakeLists.txt")
        message(FATAL_ERROR
            "Check out neug-ai/neug-nodejs at .github/nodejs-sdk-revision and set NEUG_NODEJS_SOURCE_DIR to that checkout.")
    endif()
    add_subdirectory("${NEUG_NODEJS_SOURCE_DIR}" nodejs_bind)
endif()

add_subdirectory(utils)