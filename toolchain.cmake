# Where LLVM 23 is installed on each system.
if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Darwin")
  # brew install llvm. Homebrew uses different folders on Arm and Intel.
  execute_process(
    COMMAND brew --prefix llvm
    OUTPUT_VARIABLE llvm
    OUTPUT_STRIP_TRAILING_WHITESPACE
    COMMAND_ERROR_IS_FATAL ANY
  )
  # Without this, programs link the older libc++ that comes with macOS.
  set(CMAKE_EXE_LINKER_FLAGS_INIT -L${llvm}/lib/c++)
  # Homebrew keeps this file where Clang does not look for it.
  set(CMAKE_CXX_STDLIB_MODULES_JSON ${llvm}/lib/c++/libc++.modules.json)
else()
  # https://apt.llvm.org
  set(llvm /usr/lib/llvm-23)
  # Without this, programs use GCC's standard library and linker.
  set(CMAKE_CXX_FLAGS_INIT -stdlib=libc++)
  set(CMAKE_EXE_LINKER_FLAGS_INIT "-stdlib=libc++ -fuse-ld=lld")
endif()
set(CMAKE_CXX_COMPILER ${llvm}/bin/clang++)
