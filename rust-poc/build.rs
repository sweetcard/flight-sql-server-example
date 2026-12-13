use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Compile a minimal zero-copy C++ bridge against the EXACT locked DuckDB 2.0.1 headers exported
/// by `libduckdb-sys` via Cargo's `DEP_DUCKDB_INCLUDE` (closes FA-P1-04 R13 §2.4 & R14-P2-01
/// without any hand-written DuckDB class definitions or C++ ODR mismatch):
/// - `flight_duckdb_enum_values_vector`: returns a borrowed `const duckdb::Vector*` from
///   `duckdb::EnumType::GetValuesInsertOrder` so ENUM label lengths are read zero-copy.
/// - `flight_duckdb_union_member_name_len` / `flight_duckdb_struct_child_name_len`: zero-copy
///   member/field name byte lengths for `Value::UNION` / `Value::STRUCT` copy-cost admission.
/// - Compile-time `static_assert` validating ABI upper bounds (`sizeof(duckdb::Value) <= 64`,
///   `sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) + 2 * sizeof(ArrowArray) <= 768`).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DEP_DUCKDB_INCLUDE");
    println!("cargo:rerun-if-env-changed=CXX");
    println!("cargo:rerun-if-env-changed=AR");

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
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/arrow/appender/append_data.hpp"

static_assert(sizeof(duckdb::Value) <= 64,
              "DUCKDB_VALUE_SLOT_BYTES (64) must cover sizeof(duckdb::Value)");
static_assert(sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) +
                  2 * sizeof(ArrowArray) <= 768,
              "ARROW_NODE_OVERHEAD_BYTES must cover DuckDB C++ ArrowAppendData + ArrowArray");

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

    let cxx = env::var("CXX").unwrap_or_else(|_| "c++".to_string());
    let status = Command::new(&cxx)
        .args(["-std=c++17", "-O2", "-fPIC", "-I"])
        .arg(&duckdb_include)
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

    let ar = env::var("AR").unwrap_or_else(|_| "ar".to_string());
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
