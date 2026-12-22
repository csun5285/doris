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

#pragma once

#include <memory>
#include <string>

#include "common/status.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "util/timezone_utils.h"

namespace doris {

class FunctionContext;
class IFunctionBase;
class RuntimeState;

// The non-strict CAST between two fixed types, for callers that cast many columns of the same
// types, such as one batch after another of a column iterator. open() resolves the CAST function
// and builds its execution context once; execute() only runs it.
class PreparedCast {
public:
    PreparedCast(DataTypePtr from_type, DataTypePtr to_type);
    ~PreparedCast();

    // `time_zone` decides, for example, which DATETIME '2024-01-02 03:04:05+00:00' becomes. A cast
    // on behalf of a query has to pass the one of its session.
    Status open(const std::string& time_zone = TimezoneUtils::default_time_zone);

    // Cast `column`, which holds `from_type`, into a full (non-const) column of `to_type`. The
    // result may be nullable although `to_type` is not, when the cast had to report a value it
    // could not convert.
    Status execute(const ColumnPtr& column, ColumnPtr* result) const;

private:
    DataTypePtr _from_type;
    DataTypePtr _to_type;
    // _context points into _state.
    std::unique_ptr<RuntimeState> _state;
    std::unique_ptr<FunctionContext> _context;
    std::shared_ptr<IFunctionBase> _function;
};

} // namespace doris
