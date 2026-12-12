cmake_minimum_required(VERSION 3.20)
project(memex_duckdb_filter_bridge LANGUAGES CXX)

set(DUCKDB_SOURCE_DIR "" CACHE PATH "Path to the DuckDB v2.0.1 source tree")
set(DUCKDB_INCLUDE_DIR "${DUCKDB_SOURCE_DIR}/src/include" CACHE PATH "DuckDB C++ header directory")
set(DUCKDB_V2_INCLUDE_DIR "${DUCKDB_INCLUDE_DIR}" CACHE PATH "Directory containing duckdb_v2.h")
set(DUCKDB_LIBRARY "" CACHE FILEPATH "Stock DuckDB 2.0.1 shared library or Windows import library")

if(NOT EXISTS "${DUCKDB_INCLUDE_DIR}/duckdb.hpp"
   OR NOT EXISTS "${DUCKDB_V2_INCLUDE_DIR}/duckdb_v2.h"
   OR NOT EXISTS "${DUCKDB_LIBRARY}")
  message(FATAL_ERROR "Provide the DuckDB 2.0.1 headers and shared library")
endif()

add_library(memex_duckdb_filter_bridge SHARED bridge.cpp)
target_compile_features(memex_duckdb_filter_bridge PRIVATE cxx_std_17)
target_include_directories(memex_duckdb_filter_bridge SYSTEM PRIVATE
  "${DUCKDB_INCLUDE_DIR}" "${DUCKDB_V2_INCLUDE_DIR}")
if(DUCKDB_SOURCE_DIR)
  target_include_directories(memex_duckdb_filter_bridge SYSTEM PRIVATE
    "${DUCKDB_SOURCE_DIR}/third_party/fmt/include"
    "${DUCKDB_SOURCE_DIR}/third_party/utf8proc/include")
endif()
target_link_libraries(memex_duckdb_filter_bridge PRIVATE "${DUCKDB_LIBRARY}")
set_target_properties(memex_duckdb_filter_bridge PROPERTIES
  CXX_VISIBILITY_PRESET hidden
  INSTALL_RPATH_USE_LINK_PATH TRUE)
install(TARGETS memex_duckdb_filter_bridge LIBRARY DESTINATION "." RUNTIME DESTINATION ".")
