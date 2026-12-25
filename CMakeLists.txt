cmake_minimum_required(VERSION 3.22)
project(chronoqueue VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(CHRONOQUEUE_ENABLE_TSAN "Enable ThreadSanitizer (-fsanitize=thread)" OFF)
option(CHRONOQUEUE_BUILD_TESTS "Build unit and integration tests" ON)

find_package(Threads REQUIRED)
find_package(PostgreSQL REQUIRED)
find_package(nlohmann_json 3.10 REQUIRED)

add_library(chronoqueue_core STATIC
    src/db/connection.cpp
    src/db/pool.cpp
    src/db/migrate.cpp
    src/queue/backoff.cpp
    src/queue/pg_store.cpp
    src/metrics/registry.cpp
    src/worker/registry.cpp
    src/worker/pool.cpp
    src/api/router.cpp
    src/api/server.cpp
)

target_include_directories(chronoqueue_core
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${PostgreSQL_INCLUDE_DIRS}
)

target_link_libraries(chronoqueue_core
    PUBLIC
        PostgreSQL::PostgreSQL
        nlohmann_json::nlohmann_json
        Threads::Threads
)

target_compile_options(chronoqueue_core
    PRIVATE
        -Wall -Wextra -Wpedantic
)

if(CHRONOQUEUE_ENABLE_TSAN)
    target_compile_options(chronoqueue_core PUBLIC -fsanitize=thread -g -O1 -fno-omit-frame-pointer)
    target_link_options(chronoqueue_core PUBLIC -fsanitize=thread)
endif()

add_executable(api cmd/api/main.cpp)
target_link_libraries(api PRIVATE chronoqueue_core)
target_compile_options(api PRIVATE -Wall -Wextra -Wpedantic)

add_executable(worker cmd/worker/main.cpp)
target_link_libraries(worker PRIVATE chronoqueue_core)
target_compile_options(worker PRIVATE -Wall -Wextra -Wpedantic)

add_executable(bench cmd/bench/main.cpp)
target_link_libraries(bench PRIVATE chronoqueue_core)
target_compile_options(bench PRIVATE -Wall -Wextra -Wpedantic)

set_target_properties(api worker bench PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)

if(CHRONOQUEUE_BUILD_TESTS)
    find_package(GTest QUIET)
    if(GTest_FOUND)
        enable_testing()
        add_executable(chronoqueue_unit_tests
            tests/test_backoff.cpp
            tests/test_metrics.cpp
            tests/test_api.cpp
            tests/test_worker.cpp
        )
        target_link_libraries(chronoqueue_unit_tests
            PRIVATE
                chronoqueue_core
                GTest::gtest
                GTest::gtest_main
        )
        target_compile_options(chronoqueue_unit_tests PRIVATE -Wall -Wextra -Wpedantic)
        add_test(NAME unit_tests COMMAND chronoqueue_unit_tests)

        add_executable(chronoqueue_integration_tests
            tests/test_integration.cpp
        )
        target_link_libraries(chronoqueue_integration_tests
            PRIVATE
                chronoqueue_core
                GTest::gtest
                GTest::gtest_main
        )
        target_compile_options(chronoqueue_integration_tests PRIVATE -Wall -Wextra -Wpedantic)
        add_test(NAME integration_tests COMMAND chronoqueue_integration_tests)
    else()
        message(STATUS "GTest not found; skipping test targets.")
    endif()
endif()
