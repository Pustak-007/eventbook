cmake_minimum_required(VERSION 3.24)
project(eventbook LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(warnings -Wall -Wextra -Wpedantic -Wconversion -Wshadow)

if(SKBUILD)
  find_package(pybind11 CONFIG REQUIRED)
  pybind11_add_module(_core MODULE cpp/bindings.cpp)
  target_include_directories(_core PRIVATE cpp/include)
  target_compile_options(_core PRIVATE ${warnings})
  install(TARGETS _core DESTINATION eventbook)
else()
  # Without Python: the sanitizer fuzz test. `cmake -S . -B build/fuzz && cmake --build build/fuzz`
  # The address sanitizer of Apple clang 16 aborts at start-up on macOS 27, even for an empty
  # program, so it can be switched off; bounds checks then come from the hardened libc++.
  option(ADDRESS_SANITIZER "Build the fuzz test with the address sanitizer" ON)
  set(sanitize -fsanitize=undefined -fno-sanitize-recover=all)
  if(ADDRESS_SANITIZER)
    list(APPEND sanitize -fsanitize=address)
  endif()
  enable_testing()
  add_executable(fuzz_book cpp/tests/fuzz_book.cpp)
  target_include_directories(fuzz_book PRIVATE cpp/include)
  target_compile_definitions(fuzz_book PRIVATE _GLIBCXX_ASSERTIONS
                             _LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_DEBUG)
  target_compile_options(fuzz_book PRIVATE ${warnings} -O1 -g ${sanitize})
  target_link_options(fuzz_book PRIVATE ${sanitize})
  add_test(NAME fuzz_book COMMAND fuzz_book)
endif()
