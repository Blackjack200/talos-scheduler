cmake_minimum_required(VERSION 3.25)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

#-------------------------------------------------------------------
# Project Definition
#-------------------------------------------------------------------
project(talos_scheduler
    VERSION 0.1.0
    DESCRIPTION "High-performance data-driven task scheduler for robotics"
    LANGUAGES CXX
)

#-------------------------------------------------------------------
# C++ Standard
#-------------------------------------------------------------------
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

#-------------------------------------------------------------------
# Build Options
#-------------------------------------------------------------------
option(TALOS_BUILD_EXAMPLES "Build examples" ON)
option(TALOS_BUILD_TESTS "Build tests" OFF)
option(TALOS_ENABLE_SANITIZERS "Enable sanitizers (Debug only)" OFF)

#-------------------------------------------------------------------
# Global Compiler Options
#-------------------------------------------------------------------
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wsign-conversion
        -Wshadow
        -Wnon-virtual-dtor
        -Wold-style-cast
        -Wcast-align
        -Wunused
        -Woverloaded-virtual
    )
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "MSVC")
    add_compile_options(
        /W4
        /permissive-
        /Zc:__cplusplus
        /Zc:preprocessor
    )
endif()

#-------------------------------------------------------------------
# Sanitizers (Debug builds only)
#-------------------------------------------------------------------
if(TALOS_ENABLE_SANITIZERS AND CMAKE_BUILD_TYPE STREQUAL "Debug")
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        add_compile_options(-fsanitize=address,undefined)
        add_link_options(-fsanitize=address,undefined)
    endif()
endif()

#-------------------------------------------------------------------
# Dependencies
#-------------------------------------------------------------------
include(FetchContent)

# Intel TBB (required)
find_package(TBB QUIET)
if(NOT TBB_FOUND)
    FetchContent_Declare(
        onetbb
        GIT_REPOSITORY https://github.com/oneapi-src/oneTBB.git
        GIT_TAG v2021.14.0
        GIT_SHALLOW TRUE
    )
    set(TBB_TEST OFF CACHE BOOL "" FORCE)
    set(TBB_EXAMPLES OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(onetbb)
endif()

# spdlog (required)
find_package(spdlog QUIET)
if(NOT spdlog_FOUND)
    FetchContent_Declare(
        spdlog
        GIT_REPOSITORY https://github.com/gabime/spdlog.git
        GIT_TAG v1.14.1
        GIT_SHALLOW TRUE
    )
    set(SPDLOG_INSTALL OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(spdlog)
endif()

# nlohmann/json (required)
find_package(nlohmann_json QUIET)
if(NOT nlohmann_json_FOUND)
    FetchContent_Declare(
        nlohmann_json
        GIT_REPOSITORY https://github.com/nlohmann/json.git
        GIT_TAG v3.11.3
        GIT_SHALLOW TRUE
    )
    set(JSON_BuildTests OFF CACHE BOOL "" FORCE)
    set(JSON_Install OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(nlohmann_json)
endif()

#-------------------------------------------------------------------
# Library Definition
#-------------------------------------------------------------------
file(GLOB_RECURSE TALOS_HEADERS
    ${CMAKE_CURRENT_SOURCE_DIR}/src/*.hpp
)

file(GLOB_RECURSE TALOS_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp
)

# Header-only interface library + compiled sources
add_library(talos_scheduler ${TALOS_SOURCES})

add_library(talos::scheduler ALIAS talos_scheduler)

target_include_directories(talos_scheduler
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src>
        $<INSTALL_INTERFACE:include>
)

target_link_libraries(talos_scheduler
    PUBLIC
        TBB::tbb
        spdlog::spdlog
        nlohmann_json::nlohmann_json
)

target_compile_features(talos_scheduler
    PUBLIC cxx_std_23
)

# Define export macro for shared library builds
set_target_properties(talos_scheduler PROPERTIES
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)

target_compile_definitions(talos_scheduler
    PRIVATE
        SCHEDULER_EXPORTS
)

#-------------------------------------------------------------------
# Examples
#-------------------------------------------------------------------
if(TALOS_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()

#-------------------------------------------------------------------
# Tests
#-------------------------------------------------------------------
if(TALOS_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

#-------------------------------------------------------------------
# Install
#-------------------------------------------------------------------
include(GNUInstallDirs)

install(TARGETS talos_scheduler
    EXPORT talos_scheduler-targets
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

install(DIRECTORY src/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/talos
    FILES_MATCHING PATTERN "*.hpp"
)

install(EXPORT talos_scheduler-targets
    FILE talos_scheduler-targets.cmake
    NAMESPACE talos::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/talos_scheduler
)

#-------------------------------------------------------------------
# Package Config
#-------------------------------------------------------------------
include(CMakePackageConfigHelpers)

configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/talos_scheduler-config.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/talos_scheduler-config.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/talos_scheduler
)

write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/talos_scheduler-config-version.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/talos_scheduler-config.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/talos_scheduler-config-version.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/talos_scheduler
)

#-------------------------------------------------------------------
# Summary
#-------------------------------------------------------------------
message(STATUS "")
message(STATUS "Talos Scheduler ${PROJECT_VERSION} Configuration:")
message(STATUS "  C++ Standard: ${CMAKE_CXX_STANDARD}")
message(STATUS "  Build Type: ${CMAKE_BUILD_TYPE}")
message(STATUS "  Build Examples: ${TALOS_BUILD_EXAMPLES}")
message(STATUS "  Build Tests: ${TALOS_BUILD_TESTS}")
message(STATUS "  Sanitizers: ${TALOS_ENABLE_SANITIZERS}")
message(STATUS "")
