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

#include "storage/index/zone_map/zone_map_cast.h"

#include <cmath>

#include "common/check.h"
#include "core/call_on_type_index.h"
#include "core/data_type/data_type_relation.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/cast/cast_to_basic_number_common.h"
#include "exprs/function/cast/cast_to_decimal.h"
#include "storage/index/zone_map/zone_map_index.h"

namespace doris::segment_v2 {
namespace {

constexpr bool is_zone_map_numeric_type(PrimitiveType type) {
    return is_int(type) || is_float_or_double(type) || is_decimalv3(type);
}

constexpr bool is_same_zone_map_family(PrimitiveType storage_type, PrimitiveType target_type) {
    return (is_int(storage_type) && is_int(target_type)) ||
           (is_float_or_double(storage_type) && is_float_or_double(target_type)) ||
           (is_decimalv3(storage_type) && is_decimalv3(target_type));
}

template <PrimitiveType StorageType, PrimitiveType TargetType>
bool cast_zone_map_endpoint_value(
        const typename PrimitiveTypeTraits<StorageType>::CppType& storage_value,
        const DataTypePtr& storage_type, const DataTypePtr& target_type,
        typename PrimitiveTypeTraits<TargetType>::CppType* target_value) {
    static_assert(is_same_zone_map_family(StorageType, TargetType));
    CastParameters params;
    if constexpr (is_int(StorageType)) {
        return CastToInt::from_int(storage_value, *target_value, params);
    } else if constexpr (is_float_or_double(StorageType)) {
        return CastToFloat::from_float(storage_value, *target_value, params);
    } else {
        static_assert(is_decimalv3(StorageType) && is_decimalv3(TargetType));
        return CastToDecimal::from_decimal(
                storage_value, storage_type->get_precision(), storage_type->get_scale(),
                *target_value, target_type->get_precision(), target_type->get_scale(), params);
    }
}

template <PrimitiveType StorageType, PrimitiveType TargetType>
bool cast_zone_map_endpoint(const Field& storage_value, const DataTypePtr& storage_type,
                            const DataTypePtr& target_type, Field* target_value) {
    using TargetCppType = typename PrimitiveTypeTraits<TargetType>::CppType;
    TargetCppType converted_value {};
    if (!cast_zone_map_endpoint_value<StorageType, TargetType>(
                storage_value.get<StorageType>(), storage_type, target_type, &converted_value)) {
        return false;
    }
    *target_value = Field::create_field<TargetType>(std::move(converted_value));
    return true;
}

bool cast_zone_map_endpoint(const Field& storage_value, const DataTypePtr& storage_type,
                            const DataTypePtr& target_type, Field* target_value) {
    bool cast_succeeded = false;
    const bool storage_type_dispatched =
            dispatch_switch_number(storage_type->get_primitive_type(), [&](auto storage_tag) {
                constexpr PrimitiveType StorageType = decltype(storage_tag)::PType;
                if constexpr (is_zone_map_numeric_type(StorageType)) {
                    const bool target_type_dispatched = dispatch_switch_number(
                            target_type->get_primitive_type(), [&](auto target_tag) {
                                constexpr PrimitiveType TargetType = decltype(target_tag)::PType;
                                if constexpr (is_same_zone_map_family(StorageType, TargetType)) {
                                    cast_succeeded =
                                            cast_zone_map_endpoint<StorageType, TargetType>(
                                                    storage_value, storage_type, target_type,
                                                    target_value);
                                    return true;
                                }
                                return false;
                            });
                    DORIS_CHECK(target_type_dispatched);
                    return true;
                }
                return false;
            });
    DORIS_CHECK(storage_type_dispatched);
    return cast_succeeded;
}

bool is_finite_float_field(const Field& field, PrimitiveType type) {
    switch (type) {
    case TYPE_FLOAT:
        return std::isfinite(field.get<TYPE_FLOAT>());
    case TYPE_DOUBLE:
        return std::isfinite(field.get<TYPE_DOUBLE>());
    default:
        return true;
    }
}

void set_conservative_zone_map(ZoneMap* zone_map) {
    zone_map->pass_all = true;
    zone_map->has_null = true;
    zone_map->has_not_null = true;
    zone_map->has_positive_inf = false;
    zone_map->has_negative_inf = false;
    zone_map->has_nan = false;
    zone_map->min_value = Field();
    zone_map->max_value = Field();
}

} // namespace

bool can_cast_zone_map(const DataTypePtr& storage_type, const DataTypePtr& read_type) {
    return classify_type_relation(storage_type, read_type) <= TypeRelation::kValueWidened;
}

void cast_zone_map(const DataTypePtr& storage_type, const DataTypePtr& read_type,
                   ZoneMap* zone_map) {
    DORIS_CHECK(zone_map != nullptr);
    const TypeRelation relation = classify_type_relation(storage_type, read_type);
    DORIS_CHECK(relation <= TypeRelation::kValueWidened)
            << "zone map of " << storage_type->get_name() << " cannot be restated as "
            << read_type->get_name();
    if (relation <= TypeRelation::kNullableWidened) {
        // The values are identical.
        return;
    }
    if (zone_map->pass_all || zone_map->has_nan || zone_map->has_positive_inf ||
        zone_map->has_negative_inf) {
        // Special values carry no ordered endpoints to convert.
        set_conservative_zone_map(zone_map);
        return;
    }
    if (!zone_map->has_not_null) {
        // Without a value the endpoints are unset or still hold the storage-typed initial values.
        zone_map->min_value = Field();
        zone_map->max_value = Field();
        return;
    }

    Field min_value;
    Field max_value;
    const bool min_cast_succeeded =
            cast_zone_map_endpoint(zone_map->min_value, storage_type, read_type, &min_value);
    const bool max_cast_succeeded =
            cast_zone_map_endpoint(zone_map->max_value, storage_type, read_type, &max_value);
    // A widening cast never overflows, and a finite value stays finite.
    DORIS_CHECK(min_cast_succeeded && max_cast_succeeded)
            << "widening zone-map cast failed from " << storage_type->get_name() << " to "
            << read_type->get_name();
    const PrimitiveType read_primitive = read_type->get_primitive_type();
    DORIS_CHECK(is_finite_float_field(min_value, read_primitive));
    DORIS_CHECK(is_finite_float_field(max_value, read_primitive));
    DORIS_CHECK(min_value <= max_value);
    zone_map->min_value = std::move(min_value);
    zone_map->max_value = std::move(max_value);
}

} // namespace doris::segment_v2
