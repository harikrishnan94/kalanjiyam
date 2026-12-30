# LLVM 23 from Homebrew, which uses a different folder on each system.
execute_process(
  COMMAND brew --prefix llvm@23
  OUTPUT_VARIABLE llvm
  OUTPUT_STRIP_TRAILING_WHITESPACE
  COMMAND_ERROR_IS_FATAL ANY
)
set(CMAKE_CXX_COMPILER ${llvm}/bin/clang++)

if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Darwin")
  # Without this, programs link the older libc++ that comes with macOS.
  set(CMAKE_EXE_LINKER_FLAGS_INIT -L${llvm}/lib/c++)
  # Homebrew keeps this file where Clang does not look for it.
  set(CMAKE_CXX_STDLIB_MODULES_JSON ${llvm}/lib/c++/libc++.modules.json)
else()
  # Without this, programs use GCC's standard library and linker.
  set(CMAKE_CXX_FLAGS_INIT -stdlib=libc++)
  # Neither the linker nor the finished program looks for libc++ in Homebrew's folder.
  set(CMAKE_EXE_LINKER_FLAGS_INIT
    "-stdlib=libc++ -fuse-ld=lld -L${llvm}/lib -Wl,-rpath,${llvm}/lib")
endif()
