cmake_minimum_required(VERSION 3.25)
project(flight_sql)

set(CMAKE_CXX_STANDARD 17)

# Default to Release if no build type specified (Arrow 23 requires a non-empty build type)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(BUILD_SQLITE_BACKEND "Build SQLite backend (deprecated)" OFF)
option(BUILD_TESTS "Build C++ integration tests" OFF)

# Function to retrieve the latest Git tag
function(get_latest_git_tag OUTPUT_VARIABLE)
    execute_process(
            COMMAND git describe --tags --abbrev=0
            WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
            OUTPUT_VARIABLE RETURN_VALUE
            OUTPUT_STRIP_TRAILING_WHITESPACE
    )
    set(${OUTPUT_VARIABLE} ${RETURN_VALUE} PARENT_SCOPE)
endfunction()

# Set the version
get_latest_git_tag(LATEST_TAG)
set(PROJECT_VERSION ${LATEST_TAG})

# Display variable values using message
message(STATUS "PROJECT_VERSION: ${PROJECT_VERSION}")

# Configure a header file with the version
configure_file(
        ${CMAKE_SOURCE_DIR}/src/library/include/version.h.in
        ${CMAKE_SOURCE_DIR}/src/library/include/version.h
)

# --------------------- Arrow ---------------------
configure_file(third_party/Arrow_CMakeLists.txt.in arrow/CMakeLists.txt)
execute_process(COMMAND "${CMAKE_COMMAND}" -G "${CMAKE_GENERATOR}" . -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/arrow"
        COMMAND_ERROR_IS_FATAL ANY
)
execute_process(COMMAND "${CMAKE_COMMAND}" --build .
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/arrow"
        COMMAND_ERROR_IS_FATAL ANY
)

# Arrow 23 doesn't build grpc++_reflection by default, but we need it
execute_process(COMMAND "${CMAKE_COMMAND}" --build . --target grpc++_reflection
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/third_party/src/arrow_project-build"
        COMMAND_ERROR_IS_FATAL ANY
)

set(ARROW_INSTALL_DIR "${CMAKE_BINARY_DIR}/third_party/arrow")

find_package(Arrow REQUIRED PATHS ${ARROW_INSTALL_DIR} NO_DEFAULT_PATH)
find_package(ArrowFlight REQUIRED PATHS ${ARROW_INSTALL_DIR} NO_DEFAULT_PATH)
find_package(ArrowFlightSql REQUIRED PATHS ${ARROW_INSTALL_DIR} NO_DEFAULT_PATH)

# --------------------- Abseil (bundled with Arrow) ---------------------
# Arrow 23's bundled_dependencies archive doesn't include all abseil symbols.
# We need to link the abseil libraries that Arrow built separately.
# On Linux, abseil libraries have circular dependencies, so we use link groups.
set(ABSL_BUILD_DIR "${CMAKE_BINARY_DIR}/third_party/src/arrow_project-build/_deps/absl-build")
file(GLOB_RECURSE ABSL_LIBRARIES "${ABSL_BUILD_DIR}/absl/*.a")

add_library(arrow_absl INTERFACE)
if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # Use linker groups to handle circular dependencies in abseil
    target_link_libraries(arrow_absl INTERFACE
            -Wl,--start-group ${ABSL_LIBRARIES} -Wl,--end-group
    )
else()
    target_link_libraries(arrow_absl INTERFACE ${ABSL_LIBRARIES})
endif()

# --------------------- gRPC Reflection ---------------------
# Arrow 23 uses FetchContent internally; gRPC libs are in the build dir
set(ARROW_BUILD_DIR "${CMAKE_BINARY_DIR}/third_party/src/arrow_project-build")
set(GRPC_REFLECTION_LIB "${ARROW_BUILD_DIR}/_deps/grpc-build/libgrpc++_reflection.a")
if(NOT EXISTS "${GRPC_REFLECTION_LIB}")
    set(GRPC_REFLECTION_LIB "")
    message(STATUS "gRPC reflection library not found - reflection support disabled")
else()
    message(STATUS "Found gRPC reflection library: ${GRPC_REFLECTION_LIB}")
endif()

# --------------------- gRPC Health Check ---------------------
set(GRPC_LIB_DIR "${ARROW_INSTALL_DIR}/lib")
file(GLOB GRPC_LIBRARIES "${GRPC_LIB_DIR}/libgrpc*.a")
# Arrow 23 doesn't install gRPC headers to its install dir; use FetchContent source dirs
set(GRPC_INCLUDE_DIR "${ARROW_BUILD_DIR}/_deps/grpc-src/include")
set(PROTOBUF_INCLUDE_DIR "${ARROW_BUILD_DIR}/_deps/protobuf-src/src")

# --------------------- SQLite (deprecated) ---------------------

if(BUILD_SQLITE_BACKEND)
    message(WARNING "SQLite backend is deprecated and will be removed in a future release.")

    configure_file(third_party/SQLite_CMakeLists.txt.in sqlite/CMakeLists.txt)
    execute_process(COMMAND "${CMAKE_COMMAND}" -G "${CMAKE_GENERATOR}" .
            WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/sqlite"
            COMMAND_ERROR_IS_FATAL ANY
    )
    execute_process(COMMAND "${CMAKE_COMMAND}" --build .
            WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/sqlite"
            COMMAND_ERROR_IS_FATAL ANY
    )

    set(SQLITE_INCLUDE_DIR "${CMAKE_BINARY_DIR}/third_party/sqlite/src/sqlite_project")
    set(SQLITE_LIBRARY_PATH "${CMAKE_BINARY_DIR}/third_party/sqlite/src/sqlite_project-build/sqlite3-sqlite3.o")

    add_library(sqlite STATIC IMPORTED)
    set_property(TARGET sqlite PROPERTY IMPORTED_LOCATION ${SQLITE_LIBRARY_PATH})
endif()

# --------------------- DuckDB ---------------------

configure_file(third_party/DuckDB_CMakeLists.txt.in duckdb/CMakeLists.txt)
execute_process(COMMAND "${CMAKE_COMMAND}" -G "${CMAKE_GENERATOR}" . -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/duckdb"
        COMMAND_ERROR_IS_FATAL ANY
)
execute_process(COMMAND "${CMAKE_COMMAND}" --build .
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/duckdb"
        COMMAND_ERROR_IS_FATAL ANY
)

set(DUCKDB_INSTALL_DIR "${CMAKE_BINARY_DIR}/third_party/duckdb")

set(DUCKDB_LIBRARY_PATH "${DUCKDB_INSTALL_DIR}/lib/libduckdb_static.a")
set(DUCKDB_INCLUDE_DIR "${DUCKDB_INSTALL_DIR}/include")

add_library(duckdb STATIC IMPORTED)
set_property(TARGET duckdb PROPERTY IMPORTED_LOCATION ${DUCKDB_LIBRARY_PATH})
set_property(TARGET duckdb APPEND PROPERTY INTERFACE_INCLUDE_DIRECTORIES ${DUCKDB_INCLUDE_DIR})

target_link_libraries(duckdb
        INTERFACE
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_fastpforlib.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_fmt.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_fsst.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_hyperloglog.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_mbedtls.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_miniz.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_pg_query.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_re2.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_utf8proc.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_yyjson.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_zstd.a"
        "${DUCKDB_INSTALL_DIR}/lib/libparquet_extension.a"
        "${DUCKDB_INSTALL_DIR}/lib/libcore_functions_extension.a"
        "${DUCKDB_INSTALL_DIR}/lib/libduckdb_skiplistlib.a"
)

# Link jemalloc_extension on Linux (x86_64 and aarch64)
if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_libraries(duckdb
            INTERFACE
            "${DUCKDB_INSTALL_DIR}/lib/libjemalloc_extension.a"
    )
endif()

# --------------------- JWT-CPP ---------------------

configure_file(third_party/JWTCPP_CMakeLists.txt.in jwt-cpp/CMakeLists.txt)
execute_process(COMMAND "${CMAKE_COMMAND}" -G "${CMAKE_GENERATOR}" . -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/jwt-cpp"
        COMMAND_ERROR_IS_FATAL ANY
)
execute_process(COMMAND "${CMAKE_COMMAND}" --build .
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}/jwt-cpp"
        COMMAND_ERROR_IS_FATAL ANY
)

set(JWT_CPP_INCLUDE_DIR "${CMAKE_BINARY_DIR}/third_party/jwt-cpp/include")

# --------------------------------------------------

find_package(Threads REQUIRED)

set(Boost_USE_STATIC_LIBS ON)
find_package(Boost COMPONENTS program_options REQUIRED)

if(BUILD_SQLITE_BACKEND)
    set(ARROW_FLIGHT_SQL_SQLITE_SERVER_SRCS
            src/sqlite/sqlite_sql_info.cc
            src/sqlite/sqlite_type_info.cc
            src/sqlite/sqlite_statement.cc
            src/sqlite/sqlite_statement_batch_reader.cc
            src/sqlite/sqlite_server.cc
            src/sqlite/sqlite_tables_schema_batch_reader.cc)
else()
    set(ARROW_FLIGHT_SQL_SQLITE_SERVER_SRCS "")
endif()

set(ARROW_FLIGHT_SQL_DUCKDB_SERVER_SRCS
        src/duckdb/duckdb_sql_info.cpp
        src/duckdb/duckdb_statement.cpp
        src/duckdb/duckdb_statement_batch_reader.cpp
        src/duckdb/duckdb_server.cpp
        src/duckdb/duckdb_tables_schema_batch_reader.cpp)

# Add header file
set(HEADER_FILES src/library/include/flight_sql_library.h)

# Add a library target
add_library(flightsqlserver STATIC
        src/library/flight_sql_library.cpp
        src/library/flight_sql_security.cpp
        ${ARROW_FLIGHT_SQL_SQLITE_SERVER_SRCS}
        ${ARROW_FLIGHT_SQL_DUCKDB_SERVER_SRCS}
)

set_target_properties(flightsqlserver PROPERTIES PUBLIC_HEADER ${HEADER_FILES})

target_include_directories(flightsqlserver PRIVATE
        src/duckdb
        ${DUCKDB_INCLUDE_DIR}
        ${JWT_CPP_INCLUDE_DIR}
        ${GRPC_INCLUDE_DIR}
        ${PROTOBUF_INCLUDE_DIR}
)

if(BUILD_SQLITE_BACKEND)
    target_include_directories(flightsqlserver PRIVATE
            src/sqlite
            ${SQLITE_INCLUDE_DIR}
    )
    target_compile_definitions(flightsqlserver PRIVATE BUILD_SQLITE_BACKEND)
endif()

target_link_libraries(flightsqlserver
        PRIVATE
        Threads::Threads
        ArrowFlightSql::arrow_flight_sql_static
        duckdb
        ${Boost_LIBRARIES}
        "-lresolv"
)

# Link abseil libraries (required by Arrow 23+)
target_link_libraries(flightsqlserver PRIVATE arrow_absl)

# Link gRPC reflection if available
if(GRPC_REFLECTION_LIB)
    target_link_libraries(flightsqlserver PRIVATE ${GRPC_REFLECTION_LIB})
    target_compile_definitions(flightsqlserver PRIVATE HAS_GRPC_REFLECTION)
endif()

if(BUILD_SQLITE_BACKEND)
    target_link_libraries(flightsqlserver PRIVATE sqlite)
endif()

if (APPLE)
    # macOS-specific libraries and options
    target_link_libraries(flightsqlserver PRIVATE "-framework CoreFoundation")
elseif (UNIX AND NOT APPLE)
    target_link_libraries(flightsqlserver PRIVATE "-lssl -lcrypto")
endif ()

# Specify the installation directory for the library
install(TARGETS flightsqlserver
        LIBRARY DESTINATION lib
        PUBLIC_HEADER DESTINATION include
)

# ------------ Server Executable section ------------
add_executable(flight_sql_server
        src/flight_sql_server.cpp
)

target_link_libraries(flight_sql_server PRIVATE
        flightsqlserver
        ${Boost_LIBRARIES}
)

target_compile_options(flight_sql_server PRIVATE "-static")

install(TARGETS flight_sql_server
        DESTINATION bin
)

# ------------ Client Executable section ------------
add_executable(flight_sql_client
        src/flight_sql_client.cpp
)

# gflags for flight_sql_client CLI
find_package(gflags QUIET)
if(NOT gflags_FOUND)
    find_library(GFLAGS_LIBRARY gflags)
endif()

target_link_libraries(flight_sql_client PRIVATE
        Threads::Threads
        ArrowFlightSql::arrow_flight_sql_static
        ${Boost_LIBRARIES}
        "-lresolv"
)

if(gflags_FOUND)
    target_link_libraries(flight_sql_client PRIVATE gflags)
elseif(GFLAGS_LIBRARY)
    target_link_libraries(flight_sql_client PRIVATE ${GFLAGS_LIBRARY})
else()
    message(WARNING "gflags not found - flight_sql_client may fail to link")
endif()

# Link abseil for client too
target_link_libraries(flight_sql_client PRIVATE arrow_absl)

if (APPLE)
    # macOS-specific libraries and options
    target_link_libraries(flight_sql_client PRIVATE "-framework CoreFoundation")
elseif (UNIX AND NOT APPLE)
    target_link_libraries(flight_sql_client PRIVATE "-lssl -lcrypto")
endif ()

target_compile_options(flight_sql_client PRIVATE "-static")

install(TARGETS flight_sql_client
        DESTINATION bin
)

# ------------ Tests section ------------
if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
