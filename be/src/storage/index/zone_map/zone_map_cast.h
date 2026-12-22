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

#include "core/data_type/data_type.h"

namespace doris::segment_v2 {

struct ZoneMap;

// Predicates are bound to the type a query reads a column as, while a zone map holds values of the
// type the segment stores. These two functions restate the zone map in the read type.
//
// That is possible when no value changes its order or turns into NULL: an added nullable wrapper
// keeps every value, and a widening keeps the order, so TINYINT [-5, 5] becomes INT [-5, 5]. A
// narrowing or a change of family (INT to DOUBLE, STRING to INT) has no such envelope, and the
// caller must do without the zone map.
bool can_cast_zone_map(const DataTypePtr& storage_type, const DataTypePtr& read_type);

// Restate `zone_map` in place. Requires can_cast_zone_map(storage_type, read_type).
void cast_zone_map(const DataTypePtr& storage_type, const DataTypePtr& read_type,
                   ZoneMap* zone_map);

} // namespace doris::segment_v2
