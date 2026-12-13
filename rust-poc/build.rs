use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Compile a minimal zero-copy C++ bridge against the EXACT locked DuckDB 2.0.1 headers exported
/// by `libduckdb-sys` via Cargo's `DEP_DUCKDB_INCLUDE` (closes FA-P1-04 R13 §2.4, R14-P2-01 &
/// R15-P2-01 with zero hand-written DuckDB class definitions and matching DEBUG/NDEBUG ODR macros):
/// - `flight_duckdb_enum_values_vector`: returns a borrowed `const duckdb::Vector*` from
///   `duckdb::EnumType::GetValuesInsertOrder` so ENUM label lengths are read zero-copy.
/// - `flight_duckdb_union_member_name_len` / `flight_duckdb_struct_child_name_len`: zero-copy
///   member/field name byte lengths for `Value::UNION` / `Value::STRUCT` copy-cost admission.
/// - Compile-time `static_assert` validating ABI upper bounds (`sizeof(duckdb::Value) <= 64`,
///   `sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) + 2 * sizeof(ArrowArray) <= 768`)
///   and exact `ArenaAllocator` / `string_t` constants (`ARENA_ALLOCATOR_INITIAL_CAPACITY == 2048`,
///   `ARENA_ALLOCATOR_MAX_CAPACITY == 16 MiB`, `string_t::INLINE_LENGTH == 12`).
/// Mirrors `cc 1.2.56`'s `target_envs` priority order (`src/lib.rs:3886-3901`):
/// `[ {env}_{target}, {env}_{target_u}, {HOST|TARGET}_{env}, {env} ]`,
/// where `kind` is `"TARGET"` iff cross-compiling (`target != host`), else `"HOST"`,
/// and `target_u` replaces both `'-'` and `'.'` with `'_'`.
fn target_env_keys(base: &str, target: &str, host: &str) -> [String; 4] {
    let kind = if !host.is_empty() && target != host {
        "TARGET"
    } else {
        "HOST"
    };
    let target_u = target.replace(['-', '.'], "_");
    [
        format!("{base}_{target}"),
        format!("{base}_{target_u}"),
        format!("{kind}_{base}"),
        base.to_string(),
    ]
}

fn resolve_tool(base: &str, target: &str, host: &str, default_bin: &str) -> String {
    let candidates = target_env_keys(base, target, host);
    for key in &candidates {
        println!("cargo:rerun-if-env-changed={key}");
    }
    for key in &candidates {
        if let Ok(val) = env::var(key) {
            if !val.trim().is_empty() {
                return val;
            }
        }
    }
    default_bin.to_string()
}

/// Accumulates `CXXFLAGS` across all 4 `cc 1.2.56` layers from lowest to highest precedence
/// (`src/lib.rs:3922-3943`): `CXXFLAGS` -> `{HOST|TARGET}_CXXFLAGS` -> `CXXFLAGS_{target_u}` ->
/// `CXXFLAGS_{target}`, appended AFTER builder flags so environment overrides match `libduckdb-sys`!
fn collect_cxxflags(target: &str, host: &str) -> Vec<String> {
    let keys = target_env_keys("CXXFLAGS", target, host);
    for key in &keys {
        println!("cargo:rerun-if-env-changed={key}");
    }
    let mut flags = Vec::new();
    for key in keys.iter().rev() {
        if let Ok(val) = env::var(key) {
            flags.extend(val.split_ascii_whitespace().map(ToString::to_string));
        }
    }
    flags
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DEP_DUCKDB_INCLUDE");
    println!("cargo:rerun-if-env-changed=DEBUG");
    println!("cargo:rerun-if-env-changed=OPT_LEVEL");
    println!("cargo:rerun-if-env-changed=PROFILE");
    println!("cargo:rerun-if-env-changed=TARGET");
    println!("cargo:rerun-if-env-changed=HOST");

    let target = env::var("TARGET").unwrap_or_default();
    let host = env::var("HOST").unwrap_or_default();
    let duckdb_include = env::var("DEP_DUCKDB_INCLUDE").expect(
        "DEP_DUCKDB_INCLUDE must be provided by direct dependency libduckdb-sys (links = \"duckdb\")",
    );
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR must be set by Cargo"));
    let cpp_path = out_dir.join("flight_duckdb_shim.cpp");
    let obj_path = out_dir.join("flight_duckdb_shim.o");
    let lib_path = out_dir.join("libflight_duckdb_shim.a");

    let cpp_src = r#"
#include <cstdint>
#include <limits>
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/arrow/appender/append_data.hpp"
#include "duckdb/storage/arena_allocator.hpp"

static_assert(sizeof(duckdb::Value) <= 64,
              "DUCKDB_VALUE_SLOT_BYTES (64) must cover sizeof(duckdb::Value)");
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
"#;

    fs::write(&cpp_path, cpp_src).expect("Failed to write flight_duckdb_shim.cpp");

    // Mirror `libduckdb-sys/build_bundled_cc.rs:125-136` so inline methods in DuckDB headers
    // (e.g. `LogicalTypeInfo::AddRef`/`Release` using `D_ASSERT` in `assert.hpp:14-39`) expand
    // identically across both translation units (closes R15-P2-01)!
    let is_debug = match env::var("DEBUG") {
        Ok(v) => v != "false" && v != "0",
        Err(_) => false,
    };
    let assert_define = if is_debug { "-DDEBUG" } else { "-DNDEBUG" };
    let opt_flag = match env::var("OPT_LEVEL").as_deref() {
        Ok("0") => "-O0",
        Ok("1") => "-O1",
        Ok("2") => "-O2",
        Ok("3") => "-O3",
        Ok("s") => "-Os",
        Ok("z") => "-Oz",
        _ => "-O2",
    };

    let cxx = resolve_tool("CXX", &target, &host, "c++");
    let mut compile_args: Vec<String> = vec![
        "-std=c++17".to_string(),
        opt_flag.to_string(),
        "-ffunction-sections".to_string(),
        "-fdata-sections".to_string(),
        "-fPIC".to_string(),
    ];
    if is_debug {
        compile_args.push("-g".to_string());
    }
    compile_args.push(assert_define.to_string());
    if target.contains("windows") {
        compile_args.push("-DDUCKDB_BUILD_LIBRARY".to_string());
    }
    compile_args.push("-I".to_string());
    compile_args.push(duckdb_include.clone());
    // Append all 4 `cc 1.2.56` CXXFLAGS layers LAST so environment overrides (e.g.
    // `HOST_CXXFLAGS=-DDUCKDB_FORCE_ASSERT`) take effect identically to `libduckdb-sys` (R16-P2-01)!
    compile_args.extend(collect_cxxflags(&target, &host));

    let args_record_path = out_dir.join("flight_duckdb_shim.compile_args.txt");
    let mut args_record = format!("CXX={cxx}\n");
    for arg in &compile_args {
        args_record.push_str(arg);
        args_record.push('\n');
    }
    fs::write(&args_record_path, args_record)
        .expect("Failed to write flight_duckdb_shim.compile_args.txt");

    let status = Command::new(&cxx)
        .args(&compile_args)
        .arg("-c")
        .arg(&cpp_path)
        .arg("-o")
        .arg(&obj_path)
        .status()
        .unwrap_or_else(|e| panic!("Failed to invoke C++ compiler '{cxx}': {e}"));
    assert!(
        status.success(),
        "C++ compiler '{cxx}' failed compiling flight_duckdb_shim.cpp with {status}"
    );

    let ar = resolve_tool("AR", &target, &host, "ar");
    let ar_status = Command::new(&ar)
        .args(["rcs"])
        .arg(&lib_path)
        .arg(&obj_path)
        .status()
        .unwrap_or_else(|e| panic!("Failed to invoke archiver '{ar}': {e}"));
    assert!(
        ar_status.success(),
        "Archiver '{ar}' failed building libflight_duckdb_shim.a with {ar_status}"
    );

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=flight_duckdb_shim");
}
