cmake_minimum_required(VERSION 4.5)

# The model needs no C++ compiler, so it is a project of its own.
option(MODEL "Check the Quint model instead of building the code" OFF)
if(MODEL)
  project(kalanjiyam_model LANGUAGES NONE)
  enable_testing()
  add_subdirectory(model)
  return()
endif()

project(kalanjiyam VERSION 0.1.0 LANGUAGES CXX)

# The lifetime checks change with every Clang release, so exactly one major
# version is supported. Apple's Clang has its own version numbers.
if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "Clang" OR NOT CMAKE_CXX_COMPILER_VERSION MATCHES "^23\\.")
  message(FATAL_ERROR "Kalanjiyam needs LLVM Clang 23. Run: cmake --workflow default")
endif()

set(CMAKE_CXX_STANDARD 26)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Check every index into a container. This is an option, not a definition, because
# CMake compiles the std module only with our options.
add_compile_options(-D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_FAST)

set(SANITIZER "" CACHE STRING "Sanitizers to build with, for example address,undefined")
if(SANITIZER)
  # Stop at the first mistake instead of printing it and going on.
  add_compile_options(-fsanitize=${SANITIZER} -fno-sanitize-recover=all)
  add_link_options(-fsanitize=${SANITIZER})
endif()

include(FetchContent)
FetchContent_Declare(
  gsl
  URL https://github.com/microsoft/GSL/archive/v4.2.2.zip
  URL_HASH SHA256=6d3e29f88f0eaefea3bdb33a4eb30807667f33ca2bd7ed208d7862976af48c2e
  SYSTEM
)
FetchContent_MakeAvailable(gsl)

# Every Clang warning is an error, except for these.
add_compile_options(
  -Weverything
  -Werror
  # These say nothing about modern code, or contradict another warning.
  -Wno-c++98-compat-pedantic
  -Wno-padded
  -Wno-switch-default
  -Wno-thread-safety-negative
  -Wno-weak-vtables
  # Rejects correct marks on most functions that look something up.
  -Wno-lifetime-safety-lifetimebound-violation
  # These find real bugs but also report correct code, so they don't stop the build.
  -Wno-error=lifetime-safety-dangling-field-moved
  -Wno-error=lifetime-safety-dangling-global-moved
  -Wno-error=lifetime-safety-invalidation
  -Wno-error=lifetime-safety-return-stack-addr-moved
  -Wno-error=lifetime-safety-use-after-scope-moved
)
enable_testing()

# Defines a target that runs a command on every C++ file that git does not ignore.
function(add_source_target name)
  add_custom_target(
    ${name}
    COMMAND
      sh -c "git ls-files -z -co --exclude-standard '*.cpp' '*.cppm' | xargs -0 -r \"$@\"" sh ${ARGN}
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    VERBATIM
  )
endfunction()

cmake_path(GET CMAKE_CXX_COMPILER PARENT_PATH llvm_bin)
cmake_host_system_information(RESULT cores QUERY NUMBER_OF_LOGICAL_CORES)
add_source_target(format ${llvm_bin}/clang-format -i)
add_source_target(check-format ${llvm_bin}/clang-format --dry-run -Werror)
# Needs the compiled modules, so build everything first.
add_source_target(tidy -n 1 -P ${cores} ${llvm_bin}/clang-tidy --quiet -p ${CMAKE_BINARY_DIR})
