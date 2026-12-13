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
#include <algorithm>
#include <cstdint>
#include <limits>
#include "duckdb/common/types.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/arrow/appender/append_data.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/coordinate_system_catalog_entry.hpp"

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
static_assert(sizeof(duckdb::CoordinateReferenceSystem) <= 96,
              "CoordinateReferenceSystem upper bound for GEOMETRY schema admission");
static_assert(sizeof(duckdb::ArrowAppendData) + 3 * sizeof(duckdb::ArrowBuffer) +
                  2 * sizeof(ArrowArray) <= 768,
              "ARROW_NODE_OVERHEAD_BYTES must cover DuckDB C++ ArrowAppendData + ArrowArray");
static_assert(duckdb::ArenaAllocator::ARENA_ALLOCATOR_INITIAL_CAPACITY == 2048,
              "DUCKDB_ARENA_INITIAL_CAP in readonly_exec.rs must match ArenaAllocator");
static_assert(duckdb::ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY == (1ULL << 24ULL),
              "DUCKDB_ARENA_MAX_CAP in readonly_exec.rs must match ArenaAllocator (16 MiB)");
static_assert(duckdb::string_t::INLINE_LENGTH == 12,
              "DUCKDB_STRING_INLINE_LENGTH in readonly_exec.rs must match string_t::INLINE_LENGTH");

static inline bool flight_checked_add(uint64_t a, uint64_t b, uint64_t *out) {
    if (b > std::numeric_limits<uint64_t>::max() - a) {
        return false;
    }
    *out = a + b;
    return true;
}

static inline bool flight_checked_mul(uint64_t a, uint64_t b, uint64_t *out) {
    if (a != 0 && b > std::numeric_limits<uint64_t>::max() / a) {
        return false;
    }
    *out = a * b;
    return true;
}

static inline bool flight_parse_hex4(const char *p, uint64_t avail, uint32_t *out) {
    if (avail < 4ULL) {
        return false;
    }
    uint32_t v = 0;
    for (uint64_t k = 0; k < 4ULL; ++k) {
        const unsigned char c = static_cast<unsigned char>(p[k]);
        uint32_t d = 0;
        if (c >= '0' && c <= '9') {
            d = static_cast<uint32_t>(c - '0');
        } else if (c >= 'a' && c <= 'f') {
            d = static_cast<uint32_t>(10 + (c - 'a'));
        } else if (c >= 'A' && c <= 'F') {
            d = static_cast<uint32_t>(10 + (c - 'A'));
        } else {
            return false;
        }
        v = (v << 4U) | d;
    }
    *out = v;
    return true;
}

// Exact constant-space simulator of yyjson_str_pool (`yyjson.hpp:5332-5345`, `yyjson.cpp:310-311`,
// `1344-1368`, `1430-1431`), tracking next planned chunk size, remaining capacity in current chunk,
// and total allocated chunk bytes across the exact string sequence written by
// `ArrowGeometry::PopulateSchema -> WriteCRS(PROJJSON)`.
struct FlightYyjsonStrPoolSim {
    static constexpr uint64_t INIT_CHUNK = 0x100ULL;
    static constexpr uint64_t MAX_CHUNK = 0x10000000ULL;
    static constexpr uint64_t CHUNK_HDR = 16ULL;
    uint64_t chunk_size = INIT_CHUNK;
    uint64_t rem = 0;
    uint64_t total_alloc = 0;

    bool alloc_str(uint64_t decoded_len) {
        uint64_t need = 0;
        if (!flight_checked_add(decoded_len, 1ULL, &need)) {
            return false;
        }
        // Exact mirror of `unsafe_yyjson_mut_str_alc`: `(size_t)(pool->end - pool->cur) <= len`.
        if (rem <= decoded_len) {
            uint64_t req_chunk = 0;
            if (!flight_checked_add(need, CHUNK_HDR, &req_chunk)) {
                return false;
            }
            uint64_t sz = std::max<uint64_t>(chunk_size, req_chunk);
            if (!flight_checked_add(total_alloc, sz, &total_alloc)) {
                return false;
            }
            rem = sz - CHUNK_HDR;
            chunk_size = (chunk_size >= MAX_CHUNK / 2ULL) ? MAX_CHUNK : (chunk_size * 2ULL);
        }
        rem -= need;
        return true;
    }
};

// Zero-alloc upper bound for ArrowGeometry::PopulateSchema -> WriteCRS(PROJJSON) +
// JSONDocument::TryParse (yyjson_read_opts) + JSONWriter::CreateCopy (yyjson_val_mut_copy with
// exact str_pool chunk simulation & 3-chunk val_pool upper bound) +
// JSONWriter::ToString (yyjson_mut_write_minify with 6*str_len+16 reserve + std::string copy) +
// ArrowSchemaMetadata::AddOption/SerializeMetadata + Rust Schema::try_from(&ffi_schema).
static bool flight_bound_projjson_schema_meta(const char *data, uint64_t len,
                                              uint64_t converted_copy_bytes,
                                              uint64_t *out_peak, uint64_t *out_resident,
                                              uint64_t *out_str_pool_alloc = nullptr) {
    bool in_str = false;
    bool in_num = false;
    uint64_t cur_str_len = 0;
    uint64_t max_str_len = 0;
    uint64_t second_max_str_len = 0;
    uint64_t num_numbers = 0;
    uint64_t struct_chars = 0;
    uint64_t depth = 0;
    uint64_t max_depth = 0;

    // Exact string allocation order in `WriteCRS(PROJJSON)` (`arrow_type_extension.cpp:465-466`):
    // 1. `root.AddString("crs_type", "projjson")` -> "crs_type" (8), "projjson" (8)
    // 2. `writer.CreateCopy(projjson_doc->GetRoot())` -> all PROJJSON strings in document order
    // 3. `root.Add("crs", copy)` -> "crs" (3) AFTER `CreateCopy` completes!
    FlightYyjsonStrPoolSim pool_sim;
    if (!pool_sim.alloc_str(8ULL) || !pool_sim.alloc_str(8ULL)) {
        return false;
    }

    auto record_str = [&](uint64_t decoded_len) -> bool {
        if (!pool_sim.alloc_str(decoded_len)) {
            return false;
        }
        if (decoded_len >= max_str_len) {
            second_max_str_len = max_str_len;
            max_str_len = decoded_len;
        } else if (decoded_len > second_max_str_len) {
            second_max_str_len = decoded_len;
        }
        return true;
    };

    for (uint64_t i = 0; i < len; ++i) {
        const unsigned char c = static_cast<unsigned char>(data[i]);
        if (in_str) {
            if (c == '\\') {
                if (i + 1ULL >= len) {
                    return false;
                }
                ++i;
                const unsigned char esc = static_cast<unsigned char>(data[i]);
                if (esc == '"' || esc == '\\' || esc == '/' || esc == 'b' || esc == 'f' ||
                    esc == 'n' || esc == 'r' || esc == 't') {
                    if (!flight_checked_add(cur_str_len, 1ULL, &cur_str_len)) {
                        return false;
                    }
                } else if (esc == 'u') {
                    uint32_t u1 = 0;
                    if (!flight_parse_hex4(data + i + 1ULL, len - i - 1ULL, &u1)) {
                        return false;
                    }
                    i += 4ULL;
                    uint64_t utf8_bytes = 0;
                    if (u1 >= 0xD800U && u1 <= 0xDBFFU) {
                        if (len - i - 1ULL < 6ULL || data[i + 1ULL] != '\\' ||
                            data[i + 2ULL] != 'u') {
                            return false;
                        }
                        uint32_t u2 = 0;
                        if (!flight_parse_hex4(data + i + 3ULL, len - i - 3ULL, &u2) ||
                            u2 < 0xDC00U || u2 > 0xDFFFU) {
                            return false;
                        }
                        i += 6ULL;
                        utf8_bytes = 4ULL;
                    } else if (u1 >= 0xDC00U && u1 <= 0xDFFFU) {
                        return false;
                    } else if (u1 <= 0x007FU) {
                        utf8_bytes = 1ULL;
                    } else if (u1 <= 0x07FFU) {
                        utf8_bytes = 2ULL;
                    } else {
                        utf8_bytes = 3ULL;
                    }
                    if (!flight_checked_add(cur_str_len, utf8_bytes, &cur_str_len)) {
                        return false;
                    }
                } else {
                    return false;
                }
            } else if (c == '"') {
                in_str = false;
                if (!record_str(cur_str_len)) {
                    return false;
                }
                cur_str_len = 0;
            } else if (c < 0x20U) {
                return false;
            } else {
                if (!flight_checked_add(cur_str_len, 1ULL, &cur_str_len)) {
                    return false;
                }
            }
        } else {
            if (c == '"') {
                in_str = true;
                in_num = false;
                cur_str_len = 0;
            } else if (c == '{' || c == '[') {
                in_num = false;
                struct_chars++;
                depth++;
                if (depth > max_depth) {
                    max_depth = depth;
                }
            } else if (c == '}' || c == ']') {
                in_num = false;
                struct_chars++;
                if (depth > 0) {
                    depth--;
                }
            } else if (c == ':' || c == ',') {
                in_num = false;
                struct_chars++;
            } else if ((c >= '0' && c <= '9') || c == '-') {
                if (!in_num) {
                    in_num = true;
                    num_numbers++;
                }
            } else if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                in_num = false;
            }
        }
    }
    if (in_str) {
        return false;
    }
    // Final outer key `"crs"` copied by `root.Add("crs", copy)` AFTER `CreateCopy` completes!
    if (!pool_sim.alloc_str(3ULL)) {
        return false;
    }

    uint64_t val_bound = 0, val_needed = 0, num_expand = 0, ser_len = 0;
    if (!flight_checked_add(struct_chars, 4ULL, &val_bound) ||
        !flight_checked_add(val_bound, 8ULL, &val_needed) ||
        !flight_checked_mul(num_numbers, 32ULL, &num_expand) ||
        !flight_checked_add(len, num_expand, &ser_len) ||
        !flight_checked_add(ser_len, 128ULL, &ser_len)) {
        return false;
    }

    // 1. yyjson_read_opts (yyjson.cpp:5872, 6260, 6675): input copy + val_hdr (16 B/val, 1.5x realloc).
    //    `read_root_minify` starts at `len / 6`, while `read_root_pretty` starts at `len / 16` and may
    //    trigger 1.5x realloc whenever `val_needed > init_pretty_alc`!
    uint64_t init_minify_alc = 8ULL + (len / 6ULL);
    uint64_t init_pretty_alc = 8ULL + (len / 16ULL);
    uint64_t init_val_bytes = 0, grow_val_bytes = 0, read_hdr_bytes = 0, yyjson_read_peak = 0;
    if (!flight_checked_mul(init_minify_alc, 16ULL, &init_val_bytes) ||
        !flight_checked_mul(val_needed, 40ULL, &grow_val_bytes) ||
        !flight_checked_add(len, 64ULL, &read_hdr_bytes)) {
        return false;
    }
    uint64_t val_hdr_peak = (val_needed <= init_pretty_alc)
                                ? init_val_bytes
                                : std::max<uint64_t>(init_val_bytes, grow_val_bytes);
    if (!flight_checked_add(read_hdr_bytes, val_hdr_peak, &yyjson_read_peak)) {
        return false;
    }

    // 2. JSONWriter (yyjson_mut_doc):
    //    - str_pool: exact chunk sum from `FlightYyjsonStrPoolSim`
    //    - val_pool: Chunk 1 (384 B, 16*24) + Chunk 2 (`CreateCopy` contiguous block, min 768 B) +
    //      Chunk 3 (1536 B when trailing `"crs"` key overflows Chunk 2)
    uint64_t val_plus_one = 0, val_chunk2_raw = 0, val_pool_peak = 0, writer_peak = 0;
    if (!flight_checked_add(val_needed, 1ULL, &val_plus_one) ||
        !flight_checked_mul(val_plus_one, 24ULL, &val_chunk2_raw)) {
        return false;
    }
    uint64_t val_chunk2 = std::max<uint64_t>(768ULL, val_chunk2_raw);
    if (!flight_checked_add(384ULL + 1536ULL, val_chunk2, &val_pool_peak) ||
        !flight_checked_add(pool_sim.total_alloc, val_pool_peak, &writer_peak) ||
        !flight_checked_add(writer_peak, 512ULL, &writer_peak)) {
        return false;
    }

    // Phase 1: TryParse + CreateCopy while `converted` CRS copy is still live.
    uint64_t phase1 = 0;
    if (!flight_checked_add(converted_copy_bytes, yyjson_read_peak, &phase1) ||
        !flight_checked_add(phase1, writer_peak, &phase1)) {
        return false;
    }

    // Phase 2 & 3: yyjson_mut_write_minify (yyjson.cpp:8923-9036) + std::string result(json, len).
    // `yyjson_mut_doc_estimated_val_num` sums Chunk 1 (15) + Chunk 2 (max(31, n)) + Chunk 3 (1).
    uint64_t est_val_plus = 0, write_init = 0, depth_plus = 0, ctx_bytes = 0;
    uint64_t ext_max = 0, ext_second = 0;
    if (!flight_checked_add(val_needed, 16ULL, &est_val_plus)) {
        return false;
    }
    uint64_t est_val_upper = std::max<uint64_t>(48ULL, est_val_plus);
    if (!flight_checked_mul(est_val_upper, 18ULL, &write_init) ||
        !flight_checked_add(write_init, 128ULL, &write_init) ||
        !flight_checked_add(max_depth, 4ULL, &depth_plus) ||
        !flight_checked_mul(depth_plus, 32ULL, &ctx_bytes) ||
        !flight_checked_mul(max_str_len, 6ULL, &ext_max) ||
        !flight_checked_add(ext_max, 64ULL, &ext_max) ||
        !flight_checked_mul(second_max_str_len, 6ULL, &ext_second) ||
        !flight_checked_add(ext_second, 64ULL, &ext_second)) {
        return false;
    }

    uint64_t other_out = (ser_len > max_str_len) ? (ser_len - max_str_len) : 0ULL;
    uint64_t pre_base = 0, pre_old_scaled = 0, after_1 = 0, b_post = 0;
    if (!flight_checked_add(other_out, ext_second, &pre_base) ||
        !flight_checked_add(pre_base, ctx_bytes, &pre_base)) {
        return false;
    }
    uint64_t pre_inc = std::max<uint64_t>(pre_base / 2ULL, ext_second);
    if (!flight_checked_add(pre_base, pre_inc, &pre_old_scaled) ||
        !flight_checked_add(pre_old_scaled, 64ULL, &pre_old_scaled)) {
        return false;
    }
    uint64_t pre_old_1 = std::max<uint64_t>(write_init, pre_old_scaled);
    uint64_t inc_1 = std::max<uint64_t>(pre_old_1 / 2ULL, ext_max);
    if (!flight_checked_add(pre_old_1, inc_1, &after_1) ||
        !flight_checked_add(after_1, 64ULL, &after_1) ||
        !flight_checked_add(ser_len, ext_second, &b_post) ||
        !flight_checked_add(b_post, ctx_bytes, &b_post)) {
        return false;
    }

    uint64_t write_realloc_peak = 0, write_final_cap = after_1;
    if (!flight_checked_add(pre_old_1, after_1, &write_realloc_peak)) {
        return false;
    }
    if (b_post > after_1) {
        uint64_t post_inc = std::max<uint64_t>(b_post / 2ULL, ext_second);
        uint64_t post_new = 0, post_pair = 0;
        if (!flight_checked_add(b_post, post_inc, &post_new) ||
            !flight_checked_add(post_new, 64ULL, &post_new) ||
            !flight_checked_add(b_post, post_new, &post_pair)) {
            return false;
        }
        write_final_cap = post_new;
        write_realloc_peak = std::max<uint64_t>(write_realloc_peak, post_pair);
    }

    uint64_t phase2 = 0, phase3 = 0, ser_2x = 0, phase4 = 0, phase5 = 0;
    if (!flight_checked_add(writer_peak, write_realloc_peak, &phase2) ||
        !flight_checked_add(writer_peak, write_final_cap, &phase3) ||
        !flight_checked_add(phase3, ser_len, &phase3) ||
        !flight_checked_add(phase3, 256ULL, &phase3) ||
        !flight_checked_mul(ser_len, 2ULL, &ser_2x) ||
        !flight_checked_add(writer_peak, ser_2x, &phase4) ||
        !flight_checked_add(phase4, 512ULL, &phase4) ||
        !flight_checked_add(ser_2x, 512ULL, &phase5)) {
        return false;
    }

    uint64_t peak = std::max({phase1, phase2, phase3, phase4, phase5});
    uint64_t resident = 0;
    if (!flight_checked_add(peak, 512ULL, &peak) ||
        !flight_checked_add(ser_len, 256ULL, &resident)) {
        return false;
    }
    *out_peak = peak;
    *out_resident = resident;
    if (out_str_pool_alloc) {
        *out_str_pool_alloc = pool_sim.total_alloc;
    }
    return true;
}

// Zero-alloc upper bound for ArrowGeometry::PopulateSchema -> WriteCRS(WKT2_2019 / AUTH_CODE / SRID).
static bool flight_bound_string_crs_schema_meta(const char *p1, uint64_t n1,
                                                const char *p2, uint64_t n2,
                                                uint64_t extra_sep,
                                                uint64_t converted_copy_bytes,
                                                uint64_t *out_peak, uint64_t *out_resident) {
    uint64_t escaped_len = extra_sep;
    auto scan = [&](const char *p, uint64_t n) -> bool {
        for (uint64_t i = 0; i < n; ++i) {
            const unsigned char c = static_cast<unsigned char>(p[i]);
            uint64_t add = 1ULL;
            if (c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' ||
                c == '\t') {
                add = 2ULL;
            } else if (c < 0x20U) {
                add = 6ULL;
            }
            if (!flight_checked_add(escaped_len, add, &escaped_len)) {
                return false;
            }
        }
        return true;
    };
    if (!scan(p1, n1) || !scan(p2, n2)) {
        return false;
    }

    uint64_t total_len = 0, ser_len = 0, writer_peak = 0, write_buf_cap = 0;
    uint64_t phase_copy = 0, phase_to_string = 0, ser_2x = 0, phase_serialize = 0, phase_ffi = 0;
    if (!flight_checked_add(n1, n2, &total_len) ||
        !flight_checked_add(total_len, extra_sep, &total_len) ||
        !flight_checked_add(escaped_len, 96ULL, &ser_len) ||
        !flight_checked_add(total_len, 2048ULL, &writer_peak) ||
        !flight_checked_mul(total_len, 6ULL, &write_buf_cap) ||
        !flight_checked_add(write_buf_cap, 384ULL, &write_buf_cap) ||
        !flight_checked_add(converted_copy_bytes, writer_peak, &phase_copy) ||
        !flight_checked_add(writer_peak, write_buf_cap, &phase_to_string) ||
        !flight_checked_add(phase_to_string, ser_len, &phase_to_string) ||
        !flight_checked_add(phase_to_string, 256ULL, &phase_to_string) ||
        !flight_checked_mul(ser_len, 2ULL, &ser_2x) ||
        !flight_checked_add(writer_peak, ser_2x, &phase_serialize) ||
        !flight_checked_add(phase_serialize, 512ULL, &phase_serialize) ||
        !flight_checked_add(ser_2x, 512ULL, &phase_ffi)) {
        return false;
    }

    uint64_t peak = std::max({phase_copy, phase_to_string, phase_serialize, phase_ffi});
    uint64_t resident = 0;
    if (!flight_checked_add(peak, 512ULL, &peak) ||
        !flight_checked_add(ser_len, 256ULL, &resident)) {
        return false;
    }
    *out_peak = peak;
    *out_resident = resident;
    return true;
}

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

extern "C" int32_t flight_duckdb_geometry_crs_bytes(const void *logical_type, uint64_t *out_bytes) {
    if (!logical_type || !out_bytes) {
        return -1;
    }
    *out_bytes = 0;
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::GEOMETRY || !duckdb::GeoType::HasCRS(lt)) {
            return 0;
        }
        const auto &crs = duckdb::GeoType::GetCRS(lt);
        uint64_t total = static_cast<uint64_t>(sizeof(duckdb::GeoTypeInfo));
        if (!flight_checked_add(total, 16ULL, &total) ||
            !flight_checked_add(total, static_cast<uint64_t>(crs.GetDefinition().size()), &total) ||
            !flight_checked_add(total, static_cast<uint64_t>(crs.GetIdentifier().size()), &total)) {
            return -1;
        }
        *out_bytes = total;
        return 0;
    } catch (...) {
        return -1;
    }
}

// Zero-alloc query returning `crs.GetIdentifier().size()` for GEOMETRY columns whose
// `WriteCRS` will invoke `Catalog::GetSystemCatalog(*ctx).GetEntry(...)` (non-PROJJSON CRS),
// or `0` when `!HasCRS` or direct complete PROJJSON. Allows the caller to atomically reserve
// `4 * ident_len` against the global `MemoryBudget` BEFORE constructing `duckdb::Identifier`!
extern "C" int32_t flight_duckdb_geometry_catalog_ident_len(const void *logical_type,
                                                            uint64_t *out_ident_len) {
    if (!logical_type || !out_ident_len) {
        return -1;
    }
    *out_ident_len = 0;
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::GEOMETRY || !duckdb::GeoType::HasCRS(lt)) {
            return 0;
        }
        const auto &crs = duckdb::GeoType::GetCRS(lt);
        if (crs.GetType() == duckdb::CoordinateReferenceSystemType::PROJJSON && crs.IsComplete()) {
            return 0;
        }
        *out_ident_len = static_cast<uint64_t>(crs.GetIdentifier().size());
        return 0;
    } catch (...) {
        return -1;
    }
}

// Fail-closed pre-export bound for ArrowGeometry::PopulateSchema (arrow_type_extension.cpp:440-518).
// Returns 0 on success and writes simultaneous export peak & post-import resident bounds;
// returns -1 on null pointers, missing ClientContext, unsupported CRS type, overflow, or exception.
extern "C" int32_t flight_duckdb_geometry_schema_meta_bound(const void *logical_type,
                                                            void *arrow_options,
                                                            uint64_t *out_export_peak,
                                                            uint64_t *out_resident_bound) {
    if (!logical_type || !out_export_peak || !out_resident_bound) {
        return -1;
    }
    *out_export_peak = 0;
    *out_resident_bound = 0;
    try {
        const auto &lt = *static_cast<const duckdb::LogicalType *>(logical_type);
        if (lt.id() != duckdb::LogicalTypeId::GEOMETRY) {
            return 0;
        }
        if (!duckdb::GeoType::HasCRS(lt)) {
            // ArrowGeometry::PopulateSchema writes geoarrow.wkb + "{}" (tiny fixed metadata).
            *out_export_peak = 2048ULL;
            *out_resident_bound = 256ULL;
            return 0;
        }

        const auto &crs = duckdb::GeoType::GetCRS(lt);
        // 1. Direct complete PROJJSON fast path mirrors CoordinateReferenceSystem::TryConvert(PROJJSON).
        if (crs.GetType() == duckdb::CoordinateReferenceSystemType::PROJJSON && crs.IsComplete()) {
            const auto &def = crs.GetDefinition();
            uint64_t conv_copy = static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
            if (!flight_checked_add(conv_copy, static_cast<uint64_t>(def.size()), &conv_copy) ||
                !flight_checked_add(conv_copy, static_cast<uint64_t>(crs.GetIdentifier().size()),
                                    &conv_copy) ||
                !flight_checked_add(conv_copy, 64ULL, &conv_copy)) {
                return -1;
            }
            return flight_bound_projjson_schema_meta(def.data(), static_cast<uint64_t>(def.size()),
                                                     conv_copy, out_export_peak,
                                                     out_resident_bound)
                       ? 0
                       : -1;
        }

        // 2. Non-PROJJSON CRS: WriteCRS checks system catalog (PROJJSON -> WKT2 -> AUTH_CODE -> SRID).
        if (!arrow_options) {
            return -1;
        }
        auto *opts_wrapper = reinterpret_cast<duckdb::CClientArrowOptionsWrapper *>(arrow_options);
        duckdb::ClientContext *ctx = opts_wrapper->properties.client_context.get();
        if (!ctx) {
            return -1;
        }

        auto run_catalog_bound = [&]() -> int32_t {
            auto &sys_catalog = duckdb::Catalog::GetSystemCatalog(*ctx);
            auto entry = sys_catalog.GetEntry(
                *ctx, duckdb::CatalogType::COORDINATE_SYSTEM_ENTRY,
                duckdb::Identifier::DefaultSchema(), duckdb::Identifier(crs.GetIdentifier()),
                duckdb::OnEntryNotFound::RETURN_NULL);
            const duckdb::CoordinateSystemCatalogEntry *crs_entry =
                entry ? &entry->Cast<duckdb::CoordinateSystemCatalogEntry>() : nullptr;

            // 2a. Catalog PROJJSON expansion (first priority in WriteCRS).
            if (crs_entry && !crs_entry->projjson_definition.empty()) {
                const auto &def = crs_entry->projjson_definition;
                uint64_t def_len = static_cast<uint64_t>(def.size());
                uint64_t conv_copy =
                    static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
                uint64_t def_2x = 0;
                if (!flight_checked_mul(def_len, 2ULL, &def_2x) ||
                    !flight_checked_add(conv_copy, def_2x, &conv_copy) ||
                    !flight_checked_add(conv_copy, 128ULL, &conv_copy)) {
                    return -1;
                }
                return flight_bound_projjson_schema_meta(def.data(), def_len, conv_copy,
                                                         out_export_peak, out_resident_bound)
                           ? 0
                           : -1;
            }

            // 2b. Complete WKT2_2019 source CRS (TryConvert(WKT2_2019) copies crs directly).
            if (crs.GetType() == duckdb::CoordinateReferenceSystemType::WKT2_2019 &&
                crs.IsComplete()) {
                const auto &def = crs.GetDefinition();
                uint64_t conv_copy =
                    static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
                if (!flight_checked_add(conv_copy, static_cast<uint64_t>(def.size()), &conv_copy) ||
                    !flight_checked_add(conv_copy, static_cast<uint64_t>(crs.GetIdentifier().size()),
                                        &conv_copy) ||
                    !flight_checked_add(conv_copy, 64ULL, &conv_copy)) {
                    return -1;
                }
                return flight_bound_string_crs_schema_meta(
                           def.data(), static_cast<uint64_t>(def.size()), "", 0ULL, 0ULL, conv_copy,
                           out_export_peak, out_resident_bound)
                           ? 0
                           : -1;
            }

            // 2c. Catalog WKT2_2019 expansion.
            if (crs_entry && !crs_entry->wkt2_2019_definition.empty()) {
                const auto &def = crs_entry->wkt2_2019_definition;
                uint64_t def_len = static_cast<uint64_t>(def.size());
                uint64_t conv_copy =
                    static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
                uint64_t def_2x = 0;
                if (!flight_checked_mul(def_len, 2ULL, &def_2x) ||
                    !flight_checked_add(conv_copy, def_2x, &conv_copy) ||
                    !flight_checked_add(conv_copy, 128ULL, &conv_copy)) {
                    return -1;
                }
                return flight_bound_string_crs_schema_meta(def.data(), def_len, "", 0ULL, 0ULL,
                                                           conv_copy, out_export_peak,
                                                           out_resident_bound)
                           ? 0
                           : -1;
            }

            // 2d. Catalog AUTH_CODE expansion (`authority + ":" + code`).
            if (crs_entry && !crs_entry->authority.empty() && !crs_entry->code.empty()) {
                uint64_t a_len = static_cast<uint64_t>(crs_entry->authority.size());
                uint64_t c_len = static_cast<uint64_t>(crs_entry->code.size());
                uint64_t tot = 0, conv_copy = static_cast<uint64_t>(
                                      sizeof(duckdb::CoordinateReferenceSystem));
                uint64_t tot_2x = 0;
                if (!flight_checked_add(a_len, c_len, &tot) ||
                    !flight_checked_add(tot, 1ULL, &tot) ||
                    !flight_checked_mul(tot, 2ULL, &tot_2x) ||
                    !flight_checked_add(conv_copy, tot_2x, &conv_copy) ||
                    !flight_checked_add(conv_copy, 128ULL, &conv_copy)) {
                    return -1;
                }
                return flight_bound_string_crs_schema_meta(crs_entry->authority.data(), a_len,
                                                           crs_entry->code.data(), c_len, 1ULL,
                                                           conv_copy, out_export_peak,
                                                           out_resident_bound)
                           ? 0
                           : -1;
            }

            // 2e. Catalog SRID expansion (`name.GetIdentifierName()`).
            if (crs_entry) {
                const auto &srid_name = crs_entry->name.GetIdentifierName();
                uint64_t s_len = static_cast<uint64_t>(srid_name.size());
                uint64_t conv_copy =
                    static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
                uint64_t s_2x = 0;
                if (!flight_checked_mul(s_len, 2ULL, &s_2x) ||
                    !flight_checked_add(conv_copy, s_2x, &conv_copy) ||
                    !flight_checked_add(conv_copy, 128ULL, &conv_copy)) {
                    return -1;
                }
                return flight_bound_string_crs_schema_meta(srid_name.data(), s_len, "", 0ULL, 0ULL,
                                                           conv_copy, out_export_peak,
                                                           out_resident_bound)
                           ? 0
                           : -1;
            }

            // 2f. Fallback (converted == nullptr): WriteCRS serializes crs.GetDefinition().
            switch (crs.GetType()) {
            case duckdb::CoordinateReferenceSystemType::AUTH_CODE:
            case duckdb::CoordinateReferenceSystemType::SRID:
            case duckdb::CoordinateReferenceSystemType::WKT2_2019: {
                const auto &def = crs.GetDefinition();
                return flight_bound_string_crs_schema_meta(
                           def.data(), static_cast<uint64_t>(def.size()), "", 0ULL, 0ULL, 64ULL,
                           out_export_peak, out_resident_bound)
                           ? 0
                           : -1;
            }
            default:
                return -1;
            }
        };

        if (ctx->transaction.HasActiveTransaction()) {
            return run_catalog_bound();
        }
        if (ctx->transaction.IsAutoCommit()) {
            int32_t rc = -1;
            ctx->RunFunctionInTransaction([&]() { rc = run_catalog_bound(); });
            return rc;
        }
        return -1;
    } catch (...) {
        return -1;
    }
}

// Wrap `duckdb_to_arrow_schema` so autocommit callers without an active transaction (such as admin
// Pooled `introspect_prepared_schemas`) can export GEOMETRY columns whose `WriteCRS` resolves
// built-in/custom CRS entries through `Catalog::GetSystemCatalog(*ctx)` without hitting
// "No active transaction", while leaving existing active transactions completely untouched.
extern "C" duckdb_error_data flight_duckdb_to_arrow_schema(duckdb_arrow_options arrow_options,
                                                           duckdb_logical_type *types,
                                                           const char **names, idx_t column_count,
                                                           struct ArrowSchema *out_schema) {
    if (!arrow_options || !out_schema) {
        return duckdb_to_arrow_schema(arrow_options, types, names, column_count, out_schema);
    }
    auto *opts_wrapper = reinterpret_cast<duckdb::CClientArrowOptionsWrapper *>(arrow_options);
    duckdb::ClientContext *ctx = opts_wrapper->properties.client_context.get();
    if (ctx && !ctx->transaction.HasActiveTransaction() && ctx->transaction.IsAutoCommit()) {
        duckdb_error_data err = nullptr;
        try {
            ctx->RunFunctionInTransaction([&]() {
                err = duckdb_to_arrow_schema(arrow_options, types, names, column_count, out_schema);
            });
        } catch (const std::exception &ex) {
            return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
        } catch (...) {
            return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT,
                                            "Unknown error during Arrow schema export");
        }
        return err;
    }
    return duckdb_to_arrow_schema(arrow_options, types, names, column_count, out_schema);
}

// Zero-copy view into `PreparedStatement::GetNames()[col_idx].GetIdentifierName()` so prepared
// schema introspection can inspect exact byte length and enforce `MemoryBudget` admission BEFORE
// allocating ANY `strdup` / `CString` column-name copy (closes FA-P1-04 R21 §2).
// Returns 0 on success; fails closed (-1) on null pointers, invalid/errored statement, or OOB index.
extern "C" int32_t flight_duckdb_prepared_column_name_view(
    duckdb_prepared_statement prepared_statement, idx_t col_idx, const char **out_data,
    uint64_t *out_len) {
    if (!prepared_statement || !out_data || !out_len) {
        return -1;
    }
    *out_data = nullptr;
    *out_len = 0;
    try {
        auto *wrapper =
            reinterpret_cast<duckdb::PreparedStatementWrapper *>(prepared_statement);
        if (!wrapper || !wrapper->statement || wrapper->statement->HasError()) {
            return -1;
        }
        const auto &names = wrapper->statement->GetNames();
        if (col_idx >= names.size()) {
            return -1;
        }
        const auto &name = names[col_idx].GetIdentifierName();
        *out_data = name.data();
        *out_len = static_cast<uint64_t>(name.size());
        return 0;
    } catch (...) {
        return -1;
    }
}

// Direct raw-byte entry point into the exact production `flight_bound_projjson_schema_meta`
// scanner so unit tests can directly cover RFC 8259 short/Unicode/surrogate escape decoding and
// malformed rejection branches without DuckDB pre-normalizing `\uXXXX` escapes (closes R21-P2-01).
extern "C" int32_t flight_duckdb_test_bound_projjson_raw(const char *data, uint64_t len,
                                                         uint64_t *out_str_pool_alloc,
                                                         uint64_t *out_export_peak,
                                                         uint64_t *out_resident_bound) {
    if ((!data && len > 0ULL) || !out_str_pool_alloc || !out_export_peak ||
        !out_resident_bound) {
        return -1;
    }
    *out_str_pool_alloc = 0;
    *out_export_peak = 0;
    *out_resident_bound = 0;
    try {
        uint64_t conv_copy = static_cast<uint64_t>(sizeof(duckdb::CoordinateReferenceSystem));
        if (!flight_checked_add(conv_copy, len, &conv_copy) ||
            !flight_checked_add(conv_copy, 64ULL, &conv_copy)) {
            return -1;
        }
        return flight_bound_projjson_schema_meta(data ? data : "", len, conv_copy,
                                                 out_export_peak, out_resident_bound,
                                                 out_str_pool_alloc)
                   ? 0
                   : -1;
    } catch (...) {
        return -1;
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
