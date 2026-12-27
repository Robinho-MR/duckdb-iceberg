cmake_minimum_required(VERSION 3.5...3.29)

project(IcebergMockExtension)

# This extension depends only on DuckDB's extension interfaces. In particular,
# none of its sources or include paths belong to the Iceberg extension.
option(ICEBERG_MOCK_BUILD_LOADABLE
       "Build the native catalog as a loadable test extension" ON)
set(ICEBERG_MOCK_BUILD_OPTIONS)
if(NOT ICEBERG_MOCK_BUILD_LOADABLE)
  list(APPEND ICEBERG_MOCK_BUILD_OPTIONS NO_LOADABLE)
endif()
build_extension_library(
  iceberg_mock ${ICEBERG_MOCK_BUILD_OPTIONS} catalog_json.cpp catalog_model.cpp
  catalog_router.cpp catalog_transport.cpp)

# The standalone API tests link HTTPFS through duckdb_link_extensions, which
# not every DuckDB build defines.
if(COMMAND duckdb_link_extensions)
  add_executable(unittest_iceberg_native test_native_catalog.cpp)
  target_include_directories(
    unittest_iceberg_native PRIVATE ${CMAKE_SOURCE_DIR}/third_party/catch
                                    ${CMAKE_SOURCE_DIR}/test/include)
  set_target_properties(
    unittest_iceberg_native PROPERTIES RUNTIME_OUTPUT_DIRECTORY
                                       ${CMAKE_BINARY_DIR}/test)
  # The model tests use DuckDB internals that are not exported by the Windows DLL.
  # Register only the extensions these tests need; Iceberg is exercised separately
  # by the SQL suite over HTTPUtil/HTTPClient.
  target_link_libraries(unittest_iceberg_native duckdb_static)
  duckdb_link_extensions(unittest_iceberg_native httpfs iceberg_mock)
endif()
