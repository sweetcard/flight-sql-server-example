#pragma once

#include <gtest/gtest.h>
#include <arrow/status.h>
#include <arrow/result.h>

/// Assert that an Arrow Status is OK
#define ASSERT_ARROW_OK(expr) \
    do { \
        auto _status = (expr); \
        ASSERT_TRUE(_status.ok()) << "Arrow error: " << _status.ToString(); \
    } while (false)

/// Assert that an Arrow Result is OK and extract value
#define ASSERT_ARROW_OK_AND_ASSIGN(var, expr) \
    auto _result_##var = (expr); \
    ASSERT_TRUE(_result_##var.ok()) << "Arrow error: " << _result_##var.status().ToString(); \
    auto var = std::move(_result_##var).ValueUnsafe()

/// Assert that an Arrow Status or Result is NOT OK (expect error)
#define ASSERT_ARROW_NOT_OK(expr) \
    do { \
        auto _status = (expr); \
        ASSERT_FALSE(_status.ok()) << "Expected error but got OK"; \
    } while (false)
