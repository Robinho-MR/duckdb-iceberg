cmake_minimum_required(VERSION 3.5...3.29)

project(iceberg)

# Iceberg is written against DuckDB's stable C++ API only
# (tools/cpp/duckdb_cpp.hpp): it includes nothing of the engine. It is built
# twice from the same sources: iceberg_extension, a static archive linked into
# the DuckDB binaries, and iceberg_loadable_extension
# (iceberg.duckdb_extension), which routes every engine call through the
# extension vtable. The sources of the engine-internal implementation in src/
# are kept for reference while the port is in progress, and are not built.

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set_extension_version_sources(iceberg)

# Deletion vectors are roaring bitmaps
find_package(roaring CONFIG REQUIRED)

# Table metadata is JSON, parsed with the yyjson DuckDB vendors. The static
# extension uses the copy linked into DuckDB, the loadable one compiles its own.
set(ICEBERG_INCLUDE_DIRS
    ${CMAKE_CURRENT_LIST_DIR}/src/v2/include ${DUCKDB_MODULE_BASE_DIR}/tools/cpp
    ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/include)

set(ICEBERG_EXTENSION_FILES
    src/v2/iceberg_v2_catalog.cpp
    src/v2/iceberg_v2_extension.cpp
    src/v2/iceberg_v2_functions.cpp
    src/v2/iceberg_v2_manifest.cpp
    src/v2/iceberg_v2_metadata.cpp
    src/v2/iceberg_v2_partition.cpp
    src/v2/iceberg_v2_scan.cpp
    src/v2/iceberg_v2_transform.cpp
    src/v2/iceberg_v2_util.cpp
    src/v2/iceberg_v2_sigv4.cpp
    src/v2/iceberg_v2_write.cpp)

build_static_extension_capi_unstable(iceberg "" ${ICEBERG_EXTENSION_FILES})
target_include_directories(iceberg_extension PRIVATE ${ICEBERG_INCLUDE_DIRS})
target_link_libraries(iceberg_extension duckdb_cpp_api duckdb_yyjson roaring::roaring)

set(ICEBERG_LOADABLE_FILES
    ${ICEBERG_EXTENSION_FILES}
    ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/yyjson.cpp)
if(EMSCRIPTEN OR WASM_LOADABLE_EXTENSIONS)
  build_loadable_extension_capi_unstable(
    iceberg "" ${ICEBERG_LOADABLE_FILES}
    ${DUCKDB_MODULE_BASE_DIR}/tools/cpp/duckdb_cpp.cpp)
else()
  build_loadable_extension_capi_unstable(iceberg "" ${ICEBERG_LOADABLE_FILES})
  target_link_libraries(iceberg_loadable_extension duckdb_cpp_api_loadable)
endif()
target_compile_definitions(iceberg_loadable_extension
                           PRIVATE DUCKDB_CPP_API_LOADABLE)
target_include_directories(iceberg_loadable_extension
                           PRIVATE ${ICEBERG_INCLUDE_DIRS})
target_link_libraries(iceberg_loadable_extension roaring::roaring)

install(
  TARGETS iceberg_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
