include(FetchContent)

FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.17.0.zip
)

# For Windows: Prevent overriding the parent project's compiler/linker settings
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)

FetchContent_MakeAvailable(googletest)

add_executable(flight_sql_integration_tests
    integration/test_authentication.cpp
    integration/test_health_check.cpp
    integration/test_readonly.cpp
    integration/test_query_timeout.cpp
    integration/test_geoarrow.cpp
)

target_include_directories(flight_sql_integration_tests PRIVATE
    ${CMAKE_SOURCE_DIR}/src/library/include
    ${CMAKE_SOURCE_DIR}/src/duckdb
    ${DUCKDB_INCLUDE_DIR}
    ${JWT_CPP_INCLUDE_DIR}
    ${GRPC_INCLUDE_DIR}
)

target_link_libraries(flight_sql_integration_tests
    GTest::gtest_main
    flightsqlserver
    ArrowFlightSql::arrow_flight_sql_static
    ${Boost_LIBRARIES}
)

if(ABSL_LIBRARIES)
    target_link_libraries(flight_sql_integration_tests ${ABSL_LIBRARIES})
endif()

if (APPLE)
    target_link_libraries(flight_sql_integration_tests "-framework CoreFoundation" "-lresolv")
elseif (UNIX AND NOT APPLE)
    target_link_libraries(flight_sql_integration_tests "-lssl -lcrypto -lresolv")
endif()

include(GoogleTest)
gtest_discover_tests(flight_sql_integration_tests)
