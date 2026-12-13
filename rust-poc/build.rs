use std::env;
use std::fs;
use std::path::PathBuf;

/// Compile a minimal zero-copy C++ bridge against the EXACT locked DuckDB 2.0.1 headers exported
/// by `libduckdb-sys` via Cargo's `DEP_DUCKDB_INCLUDE` (closes FA-P1-04 R13 §2.4, R14-P2-01,
/// R15-P2-01, R16-P2-01 & R17-P2-01):
/// - Reuses the EXACT locked `cc 1.2.56` crate and mirrors `libduckdb-sys/build_bundled_cc.rs`
///   so tool wrappers (`CXX="ccache c++"` / `CC_KNOWN_WRAPPER_CUSTOM`), inline compiler flags,
///   `CC_SHELL_ESCAPED_FLAGS`, 4-layer `HOST`/`TARGET` `CXX`/`CXXFLAGS`/`AR`/`ARFLAGS` precedence,
///   empty-string high-priority fallback, and `DEBUG`/`NDEBUG` ODR macros match `libduckdb-sys`
///   by construction.
/// - `flight_duckdb_enum_values_vector`: returns a borrowed `const duckdb::Vector*` from
///   `duckdb::EnumType::GetValuesInsertOrder` so ENUM label lengths are read zero-copy.
/// - `flight_duckdb_union_member_name_len` / `flight_duckdb_struct_child_name_len`: zero-copy
///   member/field name byte lengths for `Value::UNION` / `Value::STRUCT` copy-cost admission.
/// - Compile-time `static_assert` validating ABI upper bounds (`sizeof(duckdb::Value) <= 64`,
///   `sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) + 2 * sizeof(ArrowArray) <= 768`)
///   and exact `ArenaAllocator` / `string_t` constants (`ARENA_ALLOCATOR_INITIAL_CAPACITY == 2048`,
///   `ARENA_ALLOCATOR_MAX_CAPACITY == 16 MiB`, `string_t::INLINE_LENGTH == 12`).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DEP_DUCKDB_INCLUDE");
    println!("cargo:rerun-if-env-changed=DEBUG");
    println!("cargo:rerun-if-env-changed=TARGET");
    println!("cargo:rerun-if-env-changed=CARGO_CFG_WINDOWS");
    println!("cargo:rerun-if-env-changed=CARGO_CFG_TARGET_ENV");

    let duckdb_include = env::var("DEP_DUCKDB_INCLUDE").expect(
        "DEP_DUCKDB_INCLUDE must be provided by direct dependency libduckdb-sys (links = \"duckdb\")",
    );
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR must be set by Cargo"));
    let cpp_path = out_dir.join("flight_duckdb_shim.cpp");

    let cpp_src = r#"
#include <cstdint>
#include <limits>
#include "duckdb/common/types.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/arrow/appender/append_data.hpp"
#include "duckdb/storage/arena_allocator.hpp"

static_assert(sizeof(duckdb::Value) <= 64,
              "DUCKDB_VALUE_SLOT_BYTES (64) must cover sizeof(duckdb::Value)");
static_assert(sizeof(duckdb::DecimalTypeInfo) <= 80,
              "DUCKDB_DECIMAL_TYPE_INFO_BYTES (80) must cover sizeof(duckdb::DecimalTypeInfo)");
static_assert(sizeof(duckdb::ListTypeInfo) <= 80,
              "DUCKDB_LIST_TYPE_INFO_BYTES (80) must cover sizeof(duckdb::ListTypeInfo)");
static_assert(sizeof(duckdb::ArrayTypeInfo) <= 96,
              "DUCKDB_ARRAY_TYPE_INFO_BYTES (96) must cover sizeof(duckdb::ArrayTypeInfo)");
static_assert(sizeof(duckdb::StructTypeInfo) <= 96,
              "DUCKDB_STRUCT_TYPE_INFO_BYTES (96) must cover sizeof(duckdb::StructTypeInfo)");
static_assert(sizeof(duckdb::GeoTypeInfo) <= 144,
              "DUCKDB_GEO_TYPE_INFO_BYTES (144) must cover sizeof(duckdb::GeoTypeInfo)");
static_assert(sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) +
                  2 * sizeof(ArrowArray) <= 768,
              "ARROW_NODE_OVERHEAD_BYTES must cover DuckDB C++ ArrowAppendData + ArrowArray");
static_assert(duckdb::ArenaAllocator::ARENA_ALLOCATOR_INITIAL_CAPACITY == 2048,
              "DUCKDB_ARENA_INITIAL_CAP in readonly_exec.rs must match ArenaAllocator");
static_assert(duckdb::ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY == (1ULL << 24ULL),
              "DUCKDB_ARENA_MAX_CAP in readonly_exec.rs must match ArenaAllocator (16 MiB)");
static_assert(duckdb::string_t::INLINE_LENGTH == 12,
              "DUCKDB_STRING_INLINE_LENGTH in readonly_exec.rs must match string_t::INLINE_LENGTH");

extern "C" const void *flight_duckdb_enum_values_vector(const void *logical_type) {
    if (!logical_type) {
        return nullptr;
    }
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::ENUM) {
            return nullptr;
        }
        return static_cast<const void *>(&duckdb::EnumType::GetValuesInsertOrder(lt));
    } catch (...) {
        return nullptr;
    }
}

extern "C" uint64_t flight_duckdb_union_member_name_len(const void *logical_type, uint64_t index) {
    if (!logical_type) {
        return std::numeric_limits<uint64_t>::max();
    }
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::UNION ||
            index >= duckdb::UnionType::GetMemberCount(lt)) {
            return std::numeric_limits<uint64_t>::max();
        }
        return static_cast<uint64_t>(duckdb::UnionType::GetMemberName(lt, index).size());
    } catch (...) {
        return std::numeric_limits<uint64_t>::max();
    }
}

extern "C" uint64_t flight_duckdb_struct_child_name_len(const void *logical_type, uint64_t index) {
    if (!logical_type) {
        return std::numeric_limits<uint64_t>::max();
    }
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (!duckdb::StructType::IsStruct(lt) ||
            index >= duckdb::StructType::GetChildCount(lt)) {
            return std::numeric_limits<uint64_t>::max();
        }
        return static_cast<uint64_t>(duckdb::StructType::GetChildName(lt, index).size());
    } catch (...) {
        return std::numeric_limits<uint64_t>::max();
    }
}

extern "C" uint64_t flight_duckdb_geometry_crs_bytes(const void *logical_type) {
    if (!logical_type) {
        return 0;
    }
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::GEOMETRY || !duckdb::GeoType::HasCRS(lt)) {
            return 0;
        }
        const auto &crs = duckdb::GeoType::GetCRS(lt);
        return static_cast<uint64_t>(sizeof(duckdb::GeoTypeInfo)) + 16ULL +
               static_cast<uint64_t>(crs.GetDefinition().size()) +
               static_cast<uint64_t>(crs.GetIdentifier().size());
    } catch (...) {
        return 0;
    }
}
"#;

    fs::write(&cpp_path, cpp_src).expect("Failed to write flight_duckdb_shim.cpp");

    // Mirror `libduckdb-sys/build_bundled_cc.rs:106-141` via the exact locked `cc 1.2.56` crate
    // so compiler selection, wrapper/flag parsing, `CC_SHELL_ESCAPED_FLAGS`, 4-layer env priority,
    // archiver resolution, and `DEBUG`/`NDEBUG` ODR macros are identical by construction!
    let mut cfg = cc::Build::new();
    cfg.include(&duckdb_include)
        .file(&cpp_path)
        .cpp(true)
        .flag_if_supported("-std=c++17")
        .flag_if_supported("/std:c++17")
        .flag_if_supported("/utf-8")
        .flag_if_supported("/bigobj")
        .warnings(false)
        .flag_if_supported("-w");

    // Match `libduckdb-sys/build.rs:22-32` (`CARGO_CFG_WINDOWS` & `CARGO_CFG_TARGET_ENV == "msvc"`).
    let is_windows = env::var("CARGO_CFG_WINDOWS").is_ok();
    let is_msvc = env::var("CARGO_CFG_TARGET_ENV").is_ok_and(|v| v == "msvc");
    if is_windows && is_msvc {
        cfg.flag("/EHsc");
    }

    let is_debug = match env::var("DEBUG") {
        Ok(v) => v != "false" && v != "0",
        Err(_) => false,
    };
    if is_debug {
        cfg.define("DEBUG", None);
    } else {
        cfg.define("NDEBUG", None);
    }

    if is_windows {
        cfg.define("DUCKDB_BUILD_LIBRARY", None);
    }

    // Record the exact resolved `cc::Tool::to_command()` executable + arguments (including any
    // compiler wrapper, inline wrapper args, shell-unescaped CXXFLAGS, and DEBUG/NDEBUG macros)
    // for Step 1b ODR parity verification!
    let compiler_cmd = cfg.get_compiler().to_command();
    let args_record_path = out_dir.join("flight_duckdb_shim.compile_args.txt");
    let mut args_record = format!("CXX={}\n", compiler_cmd.get_program().to_string_lossy());
    for arg in compiler_cmd.get_args() {
        args_record.push_str(&arg.to_string_lossy());
        args_record.push('\n');
    }
    fs::write(&args_record_path, args_record)
        .expect("Failed to write flight_duckdb_shim.compile_args.txt");

    cfg.compile("flight_duckdb_shim");
}
