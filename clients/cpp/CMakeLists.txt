cmake_minimum_required(VERSION 3.16)
project(leader0pp VERSION 0.9.0 LANGUAGES C CXX)

# libleader0-client++: RAII types over libleader0-client (clients/c), built with it from source
# here, or found installed (pkg-config leader0-client) with LEADER0_SYSTEM_C=ON.
option(LEADER0_SYSTEM_C "use an installed libleader0-client" OFF)
# (on where the tests are: a release tarball, docs/RELEASING.md, has none)
if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/tests)
  option(LEADER0PP_TESTS "build the tests" ON)
else()
  option(LEADER0PP_TESTS "build the tests" OFF)
endif()
option(LEADER0_SANITIZE "build with ASan and UBSan" OFF)
option(LEADER0_COVERAGE "build with coverage (gcov)" OFF)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
include(GNUInstallDirs)

if(LEADER0_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()
if(LEADER0_COVERAGE)
  # (atomic counters: the tests run the library on several threads, whose counts raced to
  # negative ones gcovr refuses, gcc bug 68080)
  add_compile_options(--coverage -fprofile-update=atomic -O0)
  add_link_options(--coverage)
endif()

if(LEADER0_SYSTEM_C)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(LEADER0 REQUIRED IMPORTED_TARGET leader0-client)
  set(LEADER0_C PkgConfig::LEADER0)
else()
  set(LEADER0_TESTS OFF CACHE BOOL "" FORCE)
  add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../c leader0-c)
  set(LEADER0_C leader0)
endif()

add_library(leader0pp src/leader0.cpp)
set_target_properties(leader0pp PROPERTIES OUTPUT_NAME leader0-client++ VERSION ${PROJECT_VERSION} SOVERSION 0)
target_include_directories(leader0pp PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
                                            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(leader0pp PUBLIC ${LEADER0_C})
target_compile_options(leader0pp PRIVATE -Wall -Wextra -Wshadow -Wconversion -Wno-sign-conversion)

configure_file(leader0-client++.pc.in leader0-client++.pc @ONLY)
install(TARGETS leader0pp)
install(FILES include/leader0.hpp DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/leader0-client++.pc DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)

add_executable(tail_example examples/tail.cpp)
target_link_libraries(tail_example leader0pp)

if(LEADER0PP_TESTS)
  enable_testing()
  foreach(t test_unit test_acceptance)
    add_executable(cpp_${t} tests/${t}.cpp)
    target_link_libraries(cpp_${t} leader0pp)
  endforeach()
  # (it answers for a node's feeds)
  target_link_options(cpp_test_unit PRIVATE -Wl,--wrap=l0_tail_open -Wl,--wrap=l0_tail_next
                                            -Wl,--wrap=l0_follow_open -Wl,--wrap=l0_follow_next)
  add_test(NAME cpp_unit COMMAND cpp_test_unit)
  add_test(NAME cpp_acceptance COMMAND cpp_test_acceptance)
  set_tests_properties(cpp_acceptance PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 300)
endif()
