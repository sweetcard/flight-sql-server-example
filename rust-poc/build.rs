use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Compile a minimal zero-copy C++ bridge to `duckdb::EnumType::GetValuesInsertOrder`
/// (already defined inside `libduckdb-sys`'s static `libduckdb.a`) so ENUM dictionary label
/// lengths can be read directly from DuckDB's existing `FLAT_VECTOR` of `duckdb_string_t`
/// without invoking `duckdb_enum_dictionary_value` (`strdup` copy, closes FA-P1-04 R13 §2.4).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR must be set by Cargo"));
    let cpp_path = out_dir.join("flight_duckdb_enum_shim.cpp");
    let obj_path = out_dir.join("flight_duckdb_enum_shim.o");
    let lib_path = out_dir.join("libflight_duckdb_enum_shim.a");

    let cpp_src = r#"
namespace duckdb {
struct LogicalType;
class Vector;
struct EnumType {
    static const Vector &GetValuesInsertOrder(const LogicalType &type);
};
} // namespace duckdb

extern "C" const void *flight_duckdb_enum_values_vector(const void *logical_type) {
    if (!logical_type) {
        return nullptr;
    }
    try {
        return static_cast<const void *>(
            &duckdb::EnumType::GetValuesInsertOrder(
                *static_cast<const duckdb::LogicalType *>(logical_type)));
    } catch (...) {
        return nullptr;
    }
}
"#;

    fs::write(&cpp_path, cpp_src).expect("Failed to write flight_duckdb_enum_shim.cpp");

    let cxx = env::var("CXX").unwrap_or_else(|_| "c++".to_string());
    let status = Command::new(&cxx)
        .args([
            "-std=c++17",
            "-O2",
            "-fPIC",
            "-fno-rtti",
            "-c",
        ])
        .arg(&cpp_path)
        .arg("-o")
        .arg(&obj_path)
        .status()
        .unwrap_or_else(|e| panic!("Failed to invoke C++ compiler '{cxx}': {e}"));
    assert!(
        status.success(),
        "C++ compiler '{cxx}' failed compiling flight_duckdb_enum_shim.cpp with {status}"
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
        "Archiver '{ar}' failed building libflight_duckdb_enum_shim.a with {ar_status}"
    );

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=flight_duckdb_enum_shim");
}
