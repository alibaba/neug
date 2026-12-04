add_subdirectory(compiler)
add_subdirectory(execution)
add_subdirectory(extension)
add_subdirectory(storage)
add_subdirectory(transaction)
add_subdirectory(unittest)
add_subdirectory(utils)
add_subdirectory(main)
add_subdirectory(memory_leak)

# Inspect generated commands, including OBJECT libraries and binding consumers.
if(CMAKE_EXPORT_COMPILE_COMMANDS)
    find_package(Python COMPONENTS Interpreter QUIET)
    if(Python_Interpreter_FOUND)
        add_test(NAME compile_definitions_scope
            COMMAND "${Python_EXECUTABLE}"
                "${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_compile_definitions.py"
                "${CMAKE_BINARY_DIR}")
    endif()
endif()
if (BUILD_COMPILER)
    add_subdirectory(c_api)
endif()
