// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/common/prepared_cast.h"

#include <gtest/gtest.h>

#include <memory>

#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"

namespace doris {

TEST(PreparedCastTest, ExecutesManyTimes) {
    PreparedCast cast(std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt64>());
    ASSERT_TRUE(cast.open().ok());
    for (int batch = 0; batch < 3; ++batch) {
        auto column = ColumnInt32::create();
        for (int row = 0; row < batch * 2; ++row) {
            column->insert_value(batch * 10 + row);
        }
        ColumnPtr result;
        ASSERT_TRUE(cast.execute(std::move(column), &result).ok());
        ASSERT_EQ(result->size(), batch * 2);
        for (int row = 0; row < batch * 2; ++row) {
            EXPECT_EQ(result->get_int(row), batch * 10 + row);
        }
    }
}

// The cast is not strict: what cannot be converted becomes NULL.
TEST(PreparedCastTest, ReportsUnconvertibleValueAsNull) {
    PreparedCast cast(std::make_shared<DataTypeString>(),
                      make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(cast.open().ok());
    auto column = ColumnString::create();
    column->insert_data("12", 2);
    column->insert_data("abc", 3);
    ColumnPtr result;
    ASSERT_TRUE(cast.execute(std::move(column), &result).ok());
    const auto& nullable = assert_cast<const ColumnNullable&>(*result);
    ASSERT_EQ(nullable.size(), 2);
    EXPECT_FALSE(nullable.is_null_at(0));
    EXPECT_EQ(nullable.get_nested_column().get_int(0), 12);
    EXPECT_TRUE(nullable.is_null_at(1));
}

} // namespace doris
