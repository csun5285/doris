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

#include "storage/segment/cast_column_iterator.h"

#include <utility>

#include "common/exception.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_variant_v2.h"
#include "storage/index/zone_map/zone_map_cast.h"
#include "storage/index/zone_map/zone_map_index.h"

namespace doris::segment_v2 {

namespace {

// The inner iterator reads into a nullable column whenever the target is nullable. For a column
// stored NOT NULL and read as `BIGINT NULL`, the `c.NULL` access path puts the inner iterator into
// its null-map-only mode, which needs a null map to fill.
DataTypePtr read_buffer_type(const DataTypePtr& storage_type, const DataTypePtr& target_type) {
    return target_type->is_nullable() ? make_nullable(storage_type) : storage_type;
}

DataTypePtr variant_type_like(const DataTypePtr& type) {
    const DataTypePtr variant_type = std::make_shared<DataTypeVariantV2>();
    return type->is_nullable() ? make_nullable(variant_type) : variant_type;
}

} // namespace

CastColumnIterator::CastColumnIterator(ColumnIteratorUPtr inner, DataTypePtr storage_type,
                                       DataTypePtr target_type, CastSemantics semantics,
                                       std::string time_zone)
        : _inner(std::move(inner)),
          _storage_type(read_buffer_type(storage_type, target_type)),
          _target_type(std::move(target_type)),
          _cast(semantics == CastSemantics::kVariant ? variant_type_like(_storage_type)
                                                     : _storage_type,
                _target_type),
          _time_zone(std::move(time_zone)),
          _storage_column(_storage_type->create_column()) {
    DORIS_CHECK(_inner != nullptr);
    if (semantics == CastSemantics::kVariant) {
        _cast_to_variant.emplace(_storage_type, variant_type_like(_storage_type));
    }
    // Schema changes and the planner only add nullability: a stored NULL has no representation in
    // a non-nullable destination. _cast_and_append() checks the values of every batch.
    DCHECK(_target_type->is_nullable() || !_storage_type->is_nullable());
    set_column_name(_inner->column_name());
    set_read_requirement(_inner->read_requirement());
}

Status CastColumnIterator::init(const ColumnIteratorOptions& opts) {
    if (_cast_to_variant.has_value()) {
        RETURN_IF_ERROR(_cast_to_variant->open(_time_zone));
    }
    RETURN_IF_ERROR(_cast.open(_time_zone));
    return _inner->init(opts);
}

Status CastColumnIterator::next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) {
    _storage_column->clear();
    RETURN_IF_ERROR(_inner->next_batch(n, _storage_column, has_null));
    return _cast_and_append(dst, has_null);
}

Status CastColumnIterator::read_by_rowids(const rowid_t* rowids, const size_t count,
                                          MutableColumnPtr& dst) {
    _storage_column->clear();
    RETURN_IF_ERROR(_inner->read_by_rowids(rowids, count, _storage_column));
    bool has_null = false;
    return _cast_and_append(dst, &has_null);
}

Status CastColumnIterator::get_page_zone_map_count(size_t* count) {
    if (!can_cast_zone_map(_storage_type, _target_type)) {
        *count = 0;
        return Status::OK();
    }
    return _inner->get_page_zone_map_count(count);
}

Status CastColumnIterator::get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) {
    RETURN_IF_ERROR(_inner->get_page_zone_map(page_index, rows, zone_map));
    cast_zone_map(_storage_type, _target_type, zone_map);
    return Status::OK();
}

void CastColumnIterator::finalize_lazy_phase(MutableColumnPtr& /*dst*/) {
    DORIS_CHECK(false) << "CastColumnIterator does not support split-phase lazy materialization";
}

Status CastColumnIterator::_cast_and_append(MutableColumnPtr& dst, bool* has_null) {
    ColumnPtr source = _storage_column->get_ptr();
    if (_cast_to_variant.has_value()) {
        RETURN_IF_ERROR(_cast_to_variant->execute(source, &source));
    }
    ColumnPtr casted;
    RETURN_IF_ERROR(_cast.execute(source, &casted));
    // Scan output can be forced nullable independently of TabletColumn (for example by an outer
    // join). Preserve that caller-owned wrapper even when the logical cast target is non-nullable.
    if (is_column_nullable(*dst) && !is_column_nullable(*casted)) {
        casted = make_nullable(casted);
    } else if (!is_column_nullable(*dst) && is_column_nullable(*casted)) {
        // Narrowing casts may use a nullable implementation to report overflow even when the
        // declared target is non-nullable. A legitimate non-null target must not lose such NULLs.
        DORIS_CHECK(!casted->has_null())
                << "cast from " << _storage_type->get_name() << " to " << _target_type->get_name()
                << " produced NULL for a non-nullable destination";
        casted = remove_nullable(casted);
    }
    *has_null = casted->has_null();
    RETURN_IF_CATCH_EXCEPTION(dst->insert_range_from(*casted, 0, casted->size()));
    return Status::OK();
}

} // namespace doris::segment_v2
