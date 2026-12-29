---
name: write-cpp
description: >-
  Rules for safe, modern C++26 with Clang 23, modules, lifetime annotations and GSL.
  Use when generating, editing, or reviewing any C++ in this repository.
---

# Write C++

Write C++26 that passes Clang 23 and clang-tidy on the first try. Copy the forms
below instead of writing older C++ and fixing it later.

## Modules

Each component is a module with an interface and a file with the function bodies:

```cpp
// block_table.cppm
module;

#include <gsl/pointers>

export module pezhai.block_table;

import std;
import pezhai.block_id;

export namespace pezhai {
// Classes, and declarations of functions.
} // namespace pezhai
```

```cpp
// block_table.cpp
module;

#include <gsl/assert>

#include <cerrno>

module pezhai.block_table;

import std;
```

- Get the standard library with `import std;` in every file, and write `std::size_t`
  and `std::uint32_t` with `std::`. Do not write headers of our own.
- Use `#include` only for GSL, for system headers, and for macros, which modules do
  not export: `<cerrno>` for `errno`, `<cstdio>` for `stderr`, and `<cstdlib>` for
  `EXIT_SUCCESS`. From GSL, include `<gsl/assert>` for `Expects`, `<gsl/pointers>`,
  or `<gsl/util>`, not `<gsl/gsl>`.
- Put every `#include` before the imports. In a module, put it between `module;` and
  the line that names the module. Leave out `module;` if there is no `#include`.
- Export only what other modules use. Put what only the interface needs into the
  namespace without `export`. Use an unnamed namespace only in `.cpp` files, for
  every function and type that no other file uses.
- Declare functions in the interface and define them in the `.cpp` file. Define only
  templates, short functions, and constants in the interface. A constant there is
  `inline constexpr`.
- Put `constexpr` on short functions that other files call often, also inside a
  class. In a module those are not inline by themselves, so every use in another
  file would be a real call. Do not write `inline`: clang-tidy rejects it there.
- List each interface in CMake. The other files are ordinary sources:

```cmake
add_library(pezhai block_table.cpp)
target_sources(pezhai PUBLIC FILE_SET CXX_MODULES FILES block_table.cppm)
target_link_libraries(pezhai PUBLIC Microsoft.GSL::GSL)
```

## Form

### Functions

```cpp
[[nodiscard]] constexpr auto size() const noexcept -> std::size_t { return size_; }
[[nodiscard]] auto name() const [[clang::lifetimebound]] -> const std::string& { return name_; }
void insert(BlockId block, std::vector<std::byte> bytes);
const auto is_even = [](int value) -> bool { return value % 2 == 0; };
visit_all(values, [&sum](int value) -> void { sum += value; });
```

- Write every return type after the arrow, also for `main`, operators, and lambdas.
  A named function that returns nothing starts with `void`. A lambda that returns
  nothing ends with `-> void`. Leave out its `()` if it takes nothing:
  `[&runs] -> void { ... }`.
- Order the parts as `const noexcept [[mark]] -> Type override`.
- Put `[[nodiscard]]` on every function that returns a value, except assignment.
- When the definition is separate, repeat `noexcept`, `[[clang::nonblocking]]`, and
  `[[clang::noescape]]` on it, because they are part of the type. Write
  `[[nodiscard]]`, `static`, and the other marks only on the declaration.
- Return results. Do not use output parameters.
- Give parameters that could be swapped their own types, such as `FileId` below, or
  put them in a struct. Two integers or two strings next to each other are
  rejected, even if their sizes differ.
- Take a large object as `const T&` if you only read it. Take it by value if you
  keep it, and in every coroutine.
- Make a member function `static` if it does not use the object, and `const` if it
  does not change it.
- Keep functions short, with few nested branches.

### Types

```cpp
enum class FileId : std::uint32_t {};

struct BlockId {
    FileId file{};
    std::uint64_t offset = 0;

    [[nodiscard]] auto operator<=>(const BlockId&) const -> std::strong_ordering = default;
};
```

- Use a `struct` with only public members for plain data. Give numbers, enums, and
  pointers a default, but no `{}` to members that have a default constructor, such
  as `std::string`. Create it as `BlockId{.file = file, .offset = offset}`.
- Use a `class` with only private members for everything else. End their names
  with `_`. Set constant defaults at the member: `std::size_t size_ = 0;`.
- Declare none of the destructor, copy, and move functions, or all five. Most
  classes need none, because their members already do the work. `File` below
  shows a class that needs them.
- Mark a constructor that takes one argument `explicit`.
- Give a base class a virtual destructor and delete its copy and move functions.
  Write `final` on the derived class and `override` on its functions.

### Statements

- Make every variable `const` unless it changes, and set it where it is declared.
  Declare one per line.
- Always use braces, also for one line.
- Compare explicitly: `if (pointer != nullptr)`, `if (count != 0)`,
  `if (result.has_value())`.
- Return early. Do not write `else` after a `return`, nest `?:`, or use `do`.
- Name numbers: `constexpr std::size_t block_size = 4096;`. Only 0, 3, and powers
  of two may appear without a name.
- Write `10U`, `1.5F`, and `1'000'000`. Use unsigned types for `&`, `|`, `^`, `~`,
  and shifts. Constants such as `O_RDONLY | O_CLOEXEC` are fine, but do not combine
  an `int` variable with them.
- Put parentheses around `*` and `/` next to `+` and `-`: `(row * width) + column`.
- End a braced list that spans lines with a comma after its last item.
- Use `if constexpr` when the condition is known at compile time.
- Convert before you multiply: `std::size_t{count} * block_size`.
- Prefer a range `for` or a `std::ranges` algorithm to an index. Loop over
  `std::flat_map`, `views::zip`, and `views::enumerate` with
  `const auto [key, value]`, without `&`.

### Names

- Types are `CamelCase`. Functions, variables, constants, and namespaces are
  `snake_case`. Template parameters are `CamelCase` words.
- Use at least two letters. Only the loop counters `i`, `j`, and `k` may be shorter.

## Lifetimes

Own data by value or with `std::unique_ptr`. Use a reference or a view only when
the owner clearly outlives it, and mark it:

| Code | Mark |
| --- | --- |
| Constructor parameter that the object keeps pointing to | `const Table& table [[clang::lifetimebound]]` |
| Function that returns a reference or view into a parameter | `[[clang::lifetimebound]]` on that parameter |
| Member function that returns a reference or view into the object | `auto name() const [[clang::lifetimebound]] -> const std::string&` |
| Member function that stores a view in the object | `std::string_view name [[clang::lifetime_capture_by_this]]` |
| Callback or pointer used only during the call | `const F& visit [[clang::noescape]]` |

```cpp
// Reads from a table that outlives it.
class TableReader {
public:
    explicit TableReader(const Table& table [[clang::lifetimebound]]) : table_(&table) {}

    [[nodiscard]] auto find(BlockId block) const -> std::optional<std::span<const std::byte>>;

private:
    gsl::not_null<const Table*> table_;
};
```

- Do not mark an ordinary `const T&` parameter that is only read.
- Leave a member function without a mark if it returns data that the object only
  points to and that outlives the object, such as `find` above.
- Add the mark when the compiler asks for one. If the mark would be wrong, change
  the code to own the data.
- Do not wait for the compiler to ask. Clang 23 reports no missing mark when the
  view is inside a `std::optional` or `std::expected`, or comes from `subspan`,
  `substr`, `std::flat_map::find`, `std::ranges::find`, or
  `std::ranges::lower_bound`. Without the mark, callers are not checked either.
- Do not keep a reference, iterator, or view into a container while the container
  can change. Look at every `lifetime-safety-invalidation` warning. It does not
  stop the build, because it also reports correct code that changes a container
  through a reference.
- The compiler checks one function at a time and trusts calls that have no marks.
  Mark declarations in the interface, where the caller sees them.

## GSL

- Use `Expects` for what a caller must guarantee and `Ensures` for what a function
  guarantees. They stay on in release builds. Clang 23 has no contracts.
- Use `gsl::narrow_cast` after an `Expects` or a branch that proves the value fits.
  Use `gsl::narrow` when it may not fit and throwing is right. Never use
  `static_cast` to a smaller type.
- Store a pointer to someone else's object as `gsl::not_null<const T*>`. Set it
  from a marked `const T&` parameter, not from another `not_null`. The lifetime
  checks cannot see through `not_null`, so the mark on the reference does the work.
- Take a `T&` when a parameter cannot be null. Take a `gsl::not_null<T*>` only for
  a pointer that comes from C. Do not return `gsl::not_null`.
- Use `gsl::owner<T*>` for a raw pointer that a C interface makes us free. Put it
  into a `std::unique_ptr` in the same function.
- Use `gsl::finally` for cleanup that has no type of its own.
- Use `std::span`, `std::byte`, and `std::string_view`, not the GSL versions.
- `gsl::Owner` and `gsl::Pointer` in attributes belong to Clang, not to this
  library. `[[clang::lifetimebound]]` does the same work here, so prefer it.

## Coroutines

- Take parameters by value. Take a view only if the caller awaits the task in the
  same expression or keeps the data alive until the task is done.
- Put `[[nodiscard, clang::coro_return_type, clang::coro_lifetimebound]]` on every
  task type. Then a task that outlives its arguments does not compile. Use the
  project's task type if there is one. A task type and an awaiter need this one
  exception from the checks. Make `promise_type` a `struct`:

  ```cpp
  struct [[nodiscard, clang::coro_return_type, clang::coro_lifetimebound]] Task {
      // NOLINTBEGIN(readability-convert-member-functions-to-static): co_await needs an object.
      struct promise_type {
          [[nodiscard]] auto initial_suspend() noexcept -> std::suspend_always { return {}; }
          // ...
      };
      [[nodiscard]] auto await_ready() const noexcept -> bool { return false; }
      // ...
      // NOLINTEND(readability-convert-member-functions-to-static)
  };
  ```

- Pass values to a lambda coroutine as arguments: `[](std::string name) -> Task`.
  If it needs captures, write `[size](this auto) -> Task`, so that it keeps its own
  copy of them. Do not capture a `const std::string` or a `const` container.
- Read a member or container again after `co_await`. Other work on the same core
  may have changed it. Do not keep a reference, iterator, or view across it.
- Do not hold a lock across `co_await`.

## Threads

- Keep data on one core and send values that own everything they contain.
- If threads must share data, mark it with its mutex as below, and lock with
  `const std::scoped_lock lock(mutex_);`. The mark has no `[[clang::...]]` form:

  ```cpp
  mutable std::mutex mutex_;
  std::size_t total_ __attribute__((guarded_by(mutex_))) = 0;
  ```

- Say in a comment why each memory order weaker than the default is enough.
- Start threads with `std::jthread`.
- Put `noexcept [[clang::nonblocking]]` on short functions that must not lock,
  wait, or allocate, such as a queue push. Mark what they call as well.

## Errors

- Return `std::expected<T, Error>` for a failure the caller can handle, and check
  the result. Use `Expects` for a bug in the caller.
- Read `errno` right after the call and return it as a `std::error_code`, as
  `File::open` does below. Do not use `strerror`.
- Do not catch an exception only to ignore it. `main` may let one escape.

## Buffers and C interfaces

- Pass `std::span` or `std::string_view`, never a pointer and a size.
- Use `std::array` and `std::vector`. Copy with `std::ranges::copy`.
- Wrap a C interface in one small class or function. Only there, put the unsafe
  lines between `#pragma clang unsafe_buffer_usage begin` and `end`, and start
  them with a `// SAFETY:` comment that says why they are correct.

```cpp
// Owns a file descriptor.
class File {
public:
    [[nodiscard]] static auto open(const std::string& path) -> std::expected<File, std::error_code>;

    File(const File&) = delete;
    File(File&& other) noexcept : descriptor_(std::exchange(other.descriptor_, closed)) {}
    auto operator=(const File&) -> File& = delete;
    auto operator=(File&& other) noexcept -> File& {
        std::swap(descriptor_, other.descriptor_);
        return *this;
    }
    ~File();

private:
    static constexpr int closed = -1;

    explicit File(int descriptor) : descriptor_(descriptor) {}

    int descriptor_;
};

auto File::open(const std::string& path) -> std::expected<File, std::error_code> {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): POSIX declares open this way.
    const int descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (descriptor == closed) {
        return std::unexpected(std::error_code(errno, std::generic_category()));
    }
    return File(descriptor);
}
```

## Modern C++

All of this compiles with Clang 23 and its libc++:

| Use | Instead of |
| --- | --- |
| `std::expected`, `and_then`, `transform`, `or_else` | error codes, output parameters |
| `std::optional<T&>` | a pointer that may be null |
| `enum class`, `std::to_underlying` | plain `enum`, casts |
| concepts, `if constexpr`, pack indexing `Ts...[0]` | `enable_if`, recursive templates |
| `auto [...parts] = values;` with a fold expression | recursion over a tuple |
| deducing `this` | duplicate const overloads, CRTP |
| `constexpr`, `consteval`, `static_assert` | checks at run time, macros |
| ranges, `views::zip`, `enumerate`, `chunk_by`, `ranges::to`, `fold_left` | index loops |
| `std::flat_map` | `std::map` that is small or rarely changes |
| `std::mdspan` with `values[row, column]` | index arithmetic |
| `std::println`, also with `stderr`, and `std::format` | `printf`, `fputs`, streams |
| `std::bit_cast`, `std::byteswap`, `std::as_bytes` | `reinterpret_cast`, unions |
| `std::saturating_add` | overflow checks by hand |
| `auto [key, _] = entry;` | unused names |
| designated initializers | constructors that only fill members |
| `= delete("reason")` | a comment |

Clang 23 does not have these yet, so do not use them: contracts, reflection,
`std::generator`, `std::inplace_vector`, `std::function_ref`,
`std::move_only_function`, `std::copyable_function`, `std::indirect`,
`std::start_lifetime_as`, `std::stacktrace`, `<simd>`, `<hazard_pointer>`, `<rcu>`.
CMake does not support header units, such as `import <vector>;`. Do not use
`template for`: it compiles, but clang-tidy 23.1.3 crashes when the same function
checks a `std::optional`.

## Checks

Fix the code when a check fails. If the check is wrong, use
`// NOLINTNEXTLINE(check-name): reason` or a pragma for that one warning, and
tell the user.
