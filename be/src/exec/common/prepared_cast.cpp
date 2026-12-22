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

#include <utility>

#include "common/check.h"
#include "core/block/block.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "runtime/runtime_state.h"

namespace doris {

PreparedCast::PreparedCast(DataTypePtr from_type, DataTypePtr to_type)
        : _from_type(std::move(from_type)), _to_type(std::move(to_type)) {
    DORIS_CHECK(_from_type != nullptr);
    DORIS_CHECK(_to_type != nullptr);
}

PreparedCast::~PreparedCast() = default;

Status PreparedCast::open(const std::string& time_zone) {
    const ColumnsWithTypeAndName arguments {{nullptr, _from_type, ""},
                                            {nullptr, _to_type, _to_type->get_name()}};
    _function = SimpleFunctionFactory::instance().get_function("CAST", arguments, _to_type);
    if (!_function) {
        return Status::InternalError("Not found cast function {} to {}", _from_type->get_name(),
                                     _to_type->get_name());
    }
    _state = RuntimeState::create_unique();
    _state->set_timezone(time_zone);
    _context = FunctionContext::create_context(_state.get(), {}, {});
    // A string becomes a JSONB string value as it is instead of being parsed as a JSON document,
    // and the other way around.
    _context->set_string_as_jsonb_string(true);
    _context->set_jsonb_string_as_string(true);
    return Status::OK();
}

Status PreparedCast::execute(const ColumnPtr& column, ColumnPtr* result) const {
    DORIS_CHECK(_function != nullptr) << "PreparedCast is not open";
    Block block {{column, _from_type, ""},
                 {nullptr, _to_type, _to_type->get_name()},
                 {nullptr, _to_type, ""}};
    constexpr uint32_t result_position = 2;
    // TODO(lihangyu): we should handle this error in strict mode
    RETURN_IF_ERROR(
            _function->execute(_context.get(), block, {0}, result_position, column->size()));
    *result = block.get_by_position(result_position).column->convert_to_full_column_if_const();
    return Status::OK();
}

} // namespace doris
