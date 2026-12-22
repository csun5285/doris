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

#include <cstddef>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "exec/common/prepared_cast.h"
#include "storage/segment/column_reader.h"

namespace doris::segment_v2 {

enum class CastSemantics {
    // CAST(stored value AS target).
    kDirect,
    // CAST(CAST(stored value AS VARIANT) AS target), for a query that reads a VARIANT sub path as a
    // concrete type. How a path is stored is up to each segment, so the query must see what a cast
    // of the VARIANT value gives. The two differ for arrays and for pairs without a direct cast: a
    // stored INT read as ARRAY<INT> is NULL here and an error with kDirect, and [1, null] read as
    // STRING is `[1,null]` here and `[1, null]` with kDirect.
    kVariant,
};

// Materializes a column as the type a query reads it as, `target_type`, when the segment stores
// other values, `storage_type`. The inner iterator does all physical work; this one casts each
// batch it returns.
//
// A column that only gained a nullable wrapper is not wrapped: physical iterators fill a nullable
// destination from not-null data themselves, which keeps the capabilities below.
//
// The base class defaults stand for what a cast cannot forward. Bloom filters and dictionaries
// describe storage values, so a predicate on the target type cannot use them, and the output is
// never dictionary encoded whatever the inner encoding is. Access paths are applied to the inner
// iterator before it is wrapped.
class CastColumnIterator final : public ColumnIterator {
public:
    CastColumnIterator(ColumnIteratorUPtr inner, DataTypePtr storage_type, DataTypePtr target_type,
                       CastSemantics semantics, std::string time_zone);

    Status init(const ColumnIteratorOptions& opts) override;

    Status seek_to_ordinal(ordinal_t ord) override { return _inner->seek_to_ordinal(ord); }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override;

    Status read_by_rowids(const rowid_t* rowids, size_t count, MutableColumnPtr& dst) override;

    ordinal_t get_current_ordinal() const override { return _inner->get_current_ordinal(); }

    // Zone maps are restated in the target type. A pair that does not allow it reports no pages.
    Status get_page_zone_map_count(size_t* count) override;

    Status get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) override;

    void set_read_requirement(ReadRequirement requirement) override {
        _inner->set_read_requirement(requirement);
        ColumnIterator::set_read_requirement_self(_inner->read_requirement());
    }

    void set_read_requirement_self(ReadRequirement requirement) override {
        _inner->set_read_requirement_self(requirement);
        ColumnIterator::set_read_requirement_self(_inner->read_requirement());
    }

    // The three functions below keep the column out of the PREDICATE/LAZY split of nested columns.
    // The split passes one partially filled column from phase to phase, and here that would be a
    // target-typed column handed to a storage-typed iterator.
    void set_lazy_output_requirement() override {}

    bool has_lazy_read_target() const override { return false; }

    void finalize_lazy_phase(MutableColumnPtr& dst) override;

    void set_read_phase(ReadPhase mode) override {
        ColumnIterator::set_read_phase(mode);
        _inner->set_read_phase(mode);
    }

    bool need_to_read() const override { return _inner->need_to_read(); }

    Status init_prefetcher(const SegmentPrefetchParams& params) override {
        return _inner->init_prefetcher(params);
    }

    Status prepare_read_ahead(const ColumnReadAheadHint& hint) override {
        return _inner->prepare_read_ahead(hint);
    }

    void collect_prefetchers(
            std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
            PrefetcherInitMethod init_method) override {
        _inner->collect_prefetchers(prefetchers, init_method);
    }

private:
    // Cast the rows the inner iterator left in _storage_column and append them to `dst`.
    Status _cast_and_append(MutableColumnPtr& dst, bool* has_null);

    ColumnIteratorUPtr _inner;
    // The type of _storage_column: what the segment stores, nullable whenever the target is.
    DataTypePtr _storage_type;
    DataTypePtr _target_type;
    // The first step of CastSemantics::kVariant.
    std::optional<PreparedCast> _cast_to_variant;
    // From the storage type, or from VARIANT when there is a first step.
    PreparedCast _cast;
    std::string _time_zone;
    MutableColumnPtr _storage_column;
};

} // namespace doris::segment_v2
