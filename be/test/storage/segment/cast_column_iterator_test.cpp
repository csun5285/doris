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

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_relation.h"
#include "core/data_type/data_type_string.h"
#include "storage/index/zone_map/zone_map_cast.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/segment/column_read_ahead.h"
#include "storage/segment/row_ranges.h"

namespace doris::segment_v2 {
namespace {

// Stands for a physical iterator that stores TINYINT values 0, 1, 2, ... and page zone maps.
class TestStorageIterator final : public ColumnIterator {
public:
    TestStorageIterator() = default;
    TestStorageIterator(const DataTypePtr& data_type, const std::vector<ZoneMap>& page_zone_maps)
            : _data_type(data_type) {
        for (const auto& zone_map : page_zone_maps) {
            zone_map.to_proto(&_page_zone_maps.emplace_back(), data_type);
        }
    }

    Status init(const ColumnIteratorOptions& /*opts*/) override { return Status::OK(); }

    Status seek_to_ordinal(ordinal_t ord) override {
        _ordinal = ord;
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _ordinal; }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        *has_null = false;
        for (size_t i = 0; i < *n; ++i) {
            append(_ordinal++, dst);
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, size_t count, MutableColumnPtr& dst) override {
        for (size_t i = 0; i < count; ++i) {
            append(rowids[i], dst);
        }
        return Status::OK();
    }

    Status get_page_zone_map_count(size_t* count) override {
        ++page_zone_map_reads;
        *count = _page_zone_maps.size();
        return Status::OK();
    }

    Status get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) override {
        constexpr rowid_t kRowsPerPage = 10;
        *rows = RowRange(cast_set<rowid_t>(page_index) * kRowsPerPage,
                         cast_set<rowid_t>(page_index + 1) * kRowsPerPage);
        return ZoneMap::from_proto(_page_zone_maps.at(page_index), _data_type, *zone_map);
    }

    Status prepare_read_ahead(const ColumnReadAheadHint& /*hint*/) override {
        ++read_ahead_calls;
        return Status::OK();
    }

    size_t page_zone_map_reads = 0;
    size_t read_ahead_calls = 0;
    bool filled_nullable_column = false;

private:
    void append(ordinal_t value, MutableColumnPtr& dst) {
        filled_nullable_column = is_column_nullable(*dst);
        dst->insert(Field::create_field<TYPE_TINYINT>(static_cast<Int8>(value)));
    }

    DataTypePtr _data_type;
    std::vector<ZoneMapPB> _page_zone_maps;
    ordinal_t _ordinal = 0;
};

// The zone maps of one column that is stored as one type and read as another.
class CastedZoneMaps {
public:
    CastedZoneMaps(DataTypePtr storage_type, DataTypePtr target_type, ZoneMap segment_zone_map,
                   const std::vector<ZoneMap>& page_zone_maps)
            : _segment_zone_map(std::move(segment_zone_map)) {
        auto inner = std::make_unique<TestStorageIterator>(storage_type, page_zone_maps);
        _iterator = std::make_unique<CastColumnIterator>(std::move(inner), storage_type,
                                                         target_type, CastSemantics::kDirect,
                                                         TimezoneUtils::default_time_zone);
        cast_zone_map(storage_type, target_type, &_segment_zone_map);
    }

    const ZoneMap& segment_zone_map() const { return _segment_zone_map; }
    ColumnIterator* iterator() { return _iterator.get(); }

private:
    ZoneMap _segment_zone_map;
    std::unique_ptr<CastColumnIterator> _iterator;
};

template <PrimitiveType Type>
ZoneMap make_zone_map(typename PrimitiveTypeTraits<Type>::CppType min_value,
                      typename PrimitiveTypeTraits<Type>::CppType max_value) {
    ZoneMap zone_map;
    zone_map.min_value = Field::create_field<Type>(min_value);
    zone_map.max_value = Field::create_field<Type>(max_value);
    zone_map.has_not_null = true;
    return zone_map;
}

template <PredicateType Predicate>
std::shared_ptr<ColumnPredicate> make_int_column_predicate(Int32 value, bool opposite = false) {
    return create_comparison_predicate<Predicate>(0, "c", std::make_shared<DataTypeInt32>(),
                                                  Field::create_field<TYPE_INT>(value), opposite);
}

template <PredicateType Predicate>
std::shared_ptr<AndBlockColumnPredicate> make_int_predicate(Int32 value, bool opposite = false) {
    auto compound = AndBlockColumnPredicate::create_shared();
    compound->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            make_int_column_predicate<Predicate>(value, opposite)));
    return compound;
}

template <PrimitiveType Type, PredicateType Predicate>
std::shared_ptr<ColumnPredicate> make_numeric_column_predicate(
        const DataTypePtr& data_type, typename PrimitiveTypeTraits<Type>::CppType value,
        bool opposite = false) {
    return create_comparison_predicate<Predicate>(
            0, "c", data_type, Field::create_field<Type>(std::move(value)), opposite);
}

template <PrimitiveType Type, PredicateType Predicate>
std::shared_ptr<AndBlockColumnPredicate> make_numeric_predicate(
        const DataTypePtr& data_type, typename PrimitiveTypeTraits<Type>::CppType value,
        bool opposite = false) {
    auto compound = AndBlockColumnPredicate::create_shared();
    compound->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            make_numeric_column_predicate<Type, Predicate>(data_type, std::move(value), opposite)));
    return compound;
}

Status evaluate_page_row_ranges(
        ColumnIterator* iterator, const AndBlockColumnPredicate* col_predicates,
        const std::vector<std::shared_ptr<const ColumnPredicate>>* delete_predicates,
        RowRanges* row_ranges) {
    size_t num_pages = 0;
    RETURN_IF_ERROR(iterator->get_page_zone_map_count(&num_pages));
    if (num_pages == 0) {
        return Status::OK();
    }
    RowRanges kept;
    for (size_t i = 0; i < num_pages; ++i) {
        RowRange page_range;
        ZoneMap zone_map;
        RETURN_IF_ERROR(iterator->get_page_zone_map(i, &page_range, &zone_map));
        const auto result = col_predicates->evaluate_zonemap_filter(zone_map);
        if (result == ZoneMapFilterResult::kNoMatch) {
            continue;
        }
        bool deleted = false;
        if (delete_predicates != nullptr) {
            for (const auto& del_pred : *delete_predicates) {
                if (del_pred->evaluate_zonemap_filter(zone_map) == ZoneMapFilterResult::kNoMatch) {
                    deleted = true;
                    break;
                }
            }
        }
        if (!deleted) {
            kept.add(page_range);
        }
    }
    RowRanges::ranges_intersection(*row_ranges, kept, row_ranges);
    return Status::OK();
}

void expect_pages(const RowRanges& ranges, const std::vector<uint32_t>& page_indexes) {
    constexpr rowid_t kRowsPerPage = 10;
    RowRanges expected;
    for (uint32_t page_index : page_indexes) {
        expected.add(RowRange(page_index * kRowsPerPage, (page_index + 1) * kRowsPerPage));
    }
    ASSERT_EQ(ranges.range_size(), expected.range_size());
    for (size_t i = 0; i < expected.range_size(); ++i) {
        EXPECT_EQ(ranges.get_range_from(i), expected.get_range_from(i));
        EXPECT_EQ(ranges.get_range_to(i), expected.get_range_to(i));
    }
}

TEST(CastColumnIteratorTest, TinyIntToIntUsesTargetTypedSegmentAndPageZoneMaps) {
    auto storage_type = std::make_shared<DataTypeInt8>();
    auto target_type = std::make_shared<DataTypeInt32>();
    CastedZoneMaps reader(storage_type, target_type, make_zone_map<TYPE_TINYINT>(-5, 5),
                          std::vector<ZoneMap> {make_zone_map<TYPE_TINYINT>(-5, -1),
                                                make_zone_map<TYPE_TINYINT>(2, 5)});

    const ZoneMap& segment_zone_map = reader.segment_zone_map();
    EXPECT_EQ(segment_zone_map.min_value.get_type(), TYPE_INT);
    EXPECT_EQ(segment_zone_map.max_value.get_type(), TYPE_INT);
    EXPECT_EQ(segment_zone_map.min_value.get<TYPE_INT>(), -5);
    EXPECT_EQ(segment_zone_map.max_value.get<TYPE_INT>(), 5);

    auto eq_two = make_int_predicate<PredicateType::EQ>(2);
    EXPECT_EQ(eq_two->evaluate_zonemap_filter(segment_zone_map), ZoneMapFilterResult::kMayMatch);

    auto eq_one_hundred = make_int_predicate<PredicateType::EQ>(100);
    EXPECT_EQ(eq_one_hundred->evaluate_zonemap_filter(segment_zone_map),
              ZoneMapFilterResult::kNoMatch);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), eq_two.get(), nullptr, &ranges).ok());
    ASSERT_EQ(ranges.range_size(), 1);
    EXPECT_EQ(ranges.get_range_from(0), 10);
    EXPECT_EQ(ranges.get_range_to(0), 20);

    auto lt_one_hundred = make_int_column_predicate<PredicateType::LT>(100);
    EXPECT_EQ(lt_one_hundred->evaluate_zonemap_filter(segment_zone_map),
              ZoneMapFilterResult::kAllMatch);

    size_t page_count = 0;
    ASSERT_TRUE(reader.iterator()->get_page_zone_map_count(&page_count).ok());
    ASSERT_EQ(page_count, 2);
    RowRange second_page_rows;
    ZoneMap second_page_zm;
    ASSERT_TRUE(reader.iterator()->get_page_zone_map(1, &second_page_rows, &second_page_zm).ok());
    EXPECT_EQ(second_page_rows.from(), 10);
    EXPECT_EQ(second_page_rows.to(), 20);
    EXPECT_EQ(second_page_zm.min_value.get<TYPE_INT>(), 2);
    EXPECT_EQ(second_page_zm.max_value.get<TYPE_INT>(), 5);
}

// A narrowing has no envelope in the target type, so the inner zone maps are not even looked at.
TEST(CastColumnIteratorTest, UncastableZoneMapReportsNoPages) {
    auto inner = std::make_unique<TestStorageIterator>(
            std::make_shared<DataTypeInt32>(),
            std::vector<ZoneMap> {make_zone_map<TYPE_INT>(-5, 5)});
    const auto* storage = inner.get();
    CastColumnIterator iterator(std::move(inner), std::make_shared<DataTypeInt32>(),
                                std::make_shared<DataTypeInt8>(), CastSemantics::kDirect,
                                TimezoneUtils::default_time_zone);
    size_t page_count = 1;
    ASSERT_TRUE(iterator.get_page_zone_map_count(&page_count).ok());
    EXPECT_EQ(page_count, 0);
    EXPECT_EQ(storage->page_zone_map_reads, 0);
}

TEST(CastColumnIteratorTest, CastsEveryBatchAndAppends) {
    CastColumnIterator iterator(std::make_unique<TestStorageIterator>(),
                                std::make_shared<DataTypeInt8>(), std::make_shared<DataTypeInt64>(),
                                CastSemantics::kDirect, TimezoneUtils::default_time_zone);
    ASSERT_TRUE(iterator.init({}).ok());
    MutableColumnPtr values = ColumnInt64::create();
    bool has_null = true;
    size_t rows = 3;
    ASSERT_TRUE(iterator.next_batch(&rows, values, &has_null).ok());
    EXPECT_FALSE(has_null);
    rows = 2;
    ASSERT_TRUE(iterator.next_batch(&rows, values, &has_null).ok());
    const std::vector<rowid_t> rowids {7, 9};
    ASSERT_TRUE(iterator.read_by_rowids(rowids.data(), rowids.size(), values).ok());
    const std::vector<Int64> expected {0, 1, 2, 3, 4, 7, 9};
    ASSERT_EQ(values->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(assert_cast<const ColumnInt64&>(*values).get_element(i), expected[i]);
    }
}

// The null-map-only read mode of a physical iterator needs a null map to fill, also for a column
// that is stored NOT NULL. The buffer it reads into is therefore as nullable as the target.
TEST(CastColumnIteratorTest, StorageBufferFollowsTargetNullability) {
    for (const bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        DataTypePtr target_type = std::make_shared<DataTypeInt64>();
        if (nullable) {
            target_type = make_nullable(target_type);
        }
        auto inner = std::make_unique<TestStorageIterator>();
        const auto* storage = inner.get();
        CastColumnIterator iterator(std::move(inner), std::make_shared<DataTypeInt8>(), target_type,
                                    CastSemantics::kDirect, TimezoneUtils::default_time_zone);
        ASSERT_TRUE(iterator.init({}).ok());
        MutableColumnPtr values = target_type->create_column();
        size_t rows = 3;
        bool has_null = false;
        ASSERT_TRUE(iterator.next_batch(&rows, values, &has_null).ok());
        EXPECT_EQ(storage->filled_nullable_column, nullable);
        ASSERT_EQ(values->size(), 3);
        EXPECT_EQ(remove_nullable(values->get_ptr())->get_int(2), 2);
    }
}

// A scalar has no direct cast to an array. A VARIANT value that is not an array casts to NULL, so a
// query on `CAST(v['a'] AS ARRAY<BIGINT>)` can read a segment where every `a` is a number.
TEST(CastColumnIteratorTest, ScalarReadAsArrayDependsOnSemantics) {
    const DataTypePtr target_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>())));
    for (const auto semantics : {CastSemantics::kDirect, CastSemantics::kVariant}) {
        const bool through_variant = semantics == CastSemantics::kVariant;
        SCOPED_TRACE(through_variant);
        CastColumnIterator iterator(std::make_unique<TestStorageIterator>(),
                                    std::make_shared<DataTypeInt8>(), target_type, semantics,
                                    TimezoneUtils::default_time_zone);
        ASSERT_TRUE(iterator.init({}).ok());
        MutableColumnPtr values = target_type->create_column();
        size_t rows = 3;
        bool has_null = false;
        const Status status = iterator.next_batch(&rows, values, &has_null);
        ASSERT_EQ(status.ok(), through_variant) << status;
        if (through_variant) {
            ASSERT_EQ(values->size(), 3);
            EXPECT_TRUE(has_null);
            EXPECT_TRUE(values->only_null());
        }
    }
}

// For a scalar target both ways give the same values.
TEST(CastColumnIteratorTest, ScalarCastThroughVariantKeepsValues) {
    const DataTypePtr target_type = make_nullable(std::make_shared<DataTypeInt64>());
    CastColumnIterator iterator(std::make_unique<TestStorageIterator>(),
                                std::make_shared<DataTypeInt8>(), target_type,
                                CastSemantics::kVariant, TimezoneUtils::default_time_zone);
    ASSERT_TRUE(iterator.init({}).ok());
    MutableColumnPtr values = target_type->create_column();
    bool has_null = true;
    for (int batch = 0; batch < 2; ++batch) {
        size_t rows = 2;
        ASSERT_TRUE(iterator.next_batch(&rows, values, &has_null).ok());
        EXPECT_FALSE(has_null);
    }
    ASSERT_EQ(values->size(), 4);
    for (size_t i = 0; i < values->size(); ++i) {
        EXPECT_FALSE(values->is_null_at(i));
        EXPECT_EQ(remove_nullable(values->get_ptr())->get_int(i), i);
    }
}

TEST(CastColumnIteratorTest, ForwardsReadAhead) {
    auto inner = std::make_unique<TestStorageIterator>();
    const auto* storage = inner.get();
    CastColumnIterator iterator(std::move(inner), std::make_shared<DataTypeInt8>(),
                                std::make_shared<DataTypeInt64>(), CastSemantics::kDirect,
                                TimezoneUtils::default_time_zone);
    const rowid_t rowid = 3;
    ASSERT_TRUE(iterator.prepare_read_ahead(ExactRowReadAheadHint {{&rowid, 1}}).ok());
    EXPECT_EQ(storage->read_ahead_calls, 1);
}

TEST(CastColumnIteratorTest, CastedZoneMapPrunesImpossibleRangesAndEvaluatesOppositePredicates) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    auto segment_zone_map = make_zone_map<TYPE_SMALLINT>(20001, 30000);
    segment_zone_map.has_null = true;
    ZoneMap all_null_page;
    all_null_page.has_null = true;
    CastedZoneMaps reader(storage_type, target_type, std::move(segment_zone_map),
                          std::vector<ZoneMap> {std::move(all_null_page),
                                                make_zone_map<TYPE_SMALLINT>(25001, 30000)});

    const ZoneMap& casted_segment_zm = reader.segment_zone_map();

    // 200000 exceeds the SMALLINT storage domain; only the widened envelope can express it.
    auto impossible = make_int_predicate<PredicateType::GT>(200000);
    EXPECT_EQ(impossible->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kNoMatch);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(
            evaluate_page_row_ranges(reader.iterator(), impossible.get(), nullptr, &ranges).ok());
    EXPECT_TRUE(ranges.is_empty());

    auto universal = make_int_predicate<PredicateType::LT>(200000);
    EXPECT_EQ(universal->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kMayMatch);

    // Delete predicates carry opposite=true (keeping rows that do not satisfy DELETE WHERE).
    // Here DELETE WHERE c > 0 covers every non-null value on page 1, and page 0 is all-NULL so it
    // fails the query predicate c < 200000; nothing survives.
    std::vector<std::shared_ptr<const ColumnPredicate>> delete_predicates {
            make_int_column_predicate<PredicateType::GT>(0, true)};
    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), universal.get(), &delete_predicates,
                                         &ranges)
                        .ok());
    EXPECT_TRUE(ranges.is_empty());

    auto may_match = make_int_predicate<PredicateType::GT>(20000);
    EXPECT_EQ(may_match->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kMayMatch);

    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(
            evaluate_page_row_ranges(reader.iterator(), may_match.get(), nullptr, &ranges).ok());
    EXPECT_EQ(ranges.count(), 10);

    // NOT (c > 200000) holds for every row in [20001, 30000] U {NULL}, so both the segment and
    // every page match.
    auto opposite = make_int_predicate<PredicateType::GT>(200000, true);
    EXPECT_EQ(opposite->evaluate_zonemap_filter(casted_segment_zm), ZoneMapFilterResult::kAllMatch);

    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), opposite.get(), nullptr, &ranges).ok());
    EXPECT_EQ(ranges.count(), 20);
}

TEST(CastColumnIteratorTest, WideningComparisonsPruneThroughCastedPageZoneMaps) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    ZoneMap segment_zone_map = make_zone_map<TYPE_SMALLINT>(-20, 20);
    segment_zone_map.has_null = true;
    ZoneMap all_null_page;
    all_null_page.has_null = true;
    CastedZoneMaps reader(
            storage_type, target_type, std::move(segment_zone_map),
            std::vector<ZoneMap> {make_zone_map<TYPE_SMALLINT>(-20, -1),
                                  make_zone_map<TYPE_SMALLINT>(0, 0),
                                  make_zone_map<TYPE_SMALLINT>(1, 20), std::move(all_null_page)});

    const auto expect_comparison_pages = [&](const auto& predicate,
                                             const std::vector<uint32_t>& page_indexes) {
        RowRanges ranges = RowRanges::create_single(40);
        ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), predicate.get(), nullptr, &ranges)
                            .ok());
        expect_pages(ranges, page_indexes);
    };

    expect_comparison_pages(make_int_predicate<PredicateType::EQ>(0), {1});
    expect_comparison_pages(make_int_predicate<PredicateType::NE>(0), {0, 2});
    expect_comparison_pages(make_int_predicate<PredicateType::LT>(0), {0});
    expect_comparison_pages(make_int_predicate<PredicateType::LE>(0), {0, 1});
    expect_comparison_pages(make_int_predicate<PredicateType::GT>(0), {2});
    expect_comparison_pages(make_int_predicate<PredicateType::GE>(0), {1, 2});
}

TEST(CastColumnIteratorTest, NullPredicateEvaluatesAgainstCastedZoneMap) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    ZoneMap segment_zone_map = make_zone_map<TYPE_SMALLINT>(1, 10);
    segment_zone_map.has_null = true;
    ZoneMap nullable_page = make_zone_map<TYPE_SMALLINT>(1, 10);
    nullable_page.has_null = true;
    CastedZoneMaps reader(
            storage_type, target_type, std::move(segment_zone_map),
            std::vector<ZoneMap> {std::move(nullable_page), make_zone_map<TYPE_SMALLINT>(1, 10)});

    auto is_null = AndBlockColumnPredicate::create_shared();
    is_null->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            NullPredicate::create_shared(0, "c", true, TYPE_INT)));

    const ZoneMap& casted_segment_zm = reader.segment_zone_map();
    EXPECT_EQ(is_null->evaluate_zonemap_filter(casted_segment_zm), ZoneMapFilterResult::kMayMatch);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), is_null.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {0});
}

TEST(CastColumnIteratorTest, RejectsNonMonotonicStringToIntZoneMapCast) {
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeString>(),
                                   std::make_shared<DataTypeInt32>()));
}

TEST(CastColumnIteratorTest, SupportsWrapperWideningAndCastsWithinNumericFamilies) {
    // A wrapper-only difference keeps the endpoint values and is always convertible, for
    // non-numeric value types too. The reverse direction removes nullability and refuses.
    EXPECT_TRUE(can_cast_zone_map(std::make_shared<DataTypeInt32>(),
                                  make_nullable(std::make_shared<DataTypeInt32>())));
    EXPECT_TRUE(can_cast_zone_map(std::make_shared<DataTypeString>(),
                                  make_nullable(std::make_shared<DataTypeString>())));
    EXPECT_FALSE(can_cast_zone_map(make_nullable(std::make_shared<DataTypeInt32>()),
                                   std::make_shared<DataTypeInt32>()));

    // That holds for any type, although a complex column has no zone map to restate. Its elements
    // are not looked into.
    const auto int32_array =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()));
    EXPECT_EQ(classify_type_relation(int32_array, make_nullable(int32_array)),
              TypeRelation::kNullableWidened);
    EXPECT_TRUE(can_cast_zone_map(int32_array, make_nullable(int32_array)));
    EXPECT_FALSE(can_cast_zone_map(int32_array, std::make_shared<DataTypeArray>(make_nullable(
                                                        std::make_shared<DataTypeInt64>()))));

    auto decimal32 = std::make_shared<DataTypeDecimal32>(9, 2);
    auto decimal64 = std::make_shared<DataTypeDecimal64>(18, 4);
    auto decimal128 = std::make_shared<DataTypeDecimal128>(38, 6);
    auto decimal256 = std::make_shared<DataTypeDecimal256>(76, 8);

    EXPECT_TRUE(can_cast_zone_map(std::make_shared<DataTypeInt16>(),
                                  std::make_shared<DataTypeInt64>()));
    EXPECT_TRUE(can_cast_zone_map(std::make_shared<DataTypeFloat32>(),
                                  std::make_shared<DataTypeFloat64>()));
    EXPECT_TRUE(can_cast_zone_map(decimal32, decimal64));
    EXPECT_TRUE(can_cast_zone_map(decimal128, decimal256));

    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeInt16>(),
                                   std::make_shared<DataTypeFloat32>()));
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeFloat64>(),
                                   std::make_shared<DataTypeInt32>()));
    EXPECT_FALSE(can_cast_zone_map(decimal64, std::make_shared<DataTypeFloat64>()));
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeFloat64>(), decimal64));
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeInt64>(), decimal64));
    EXPECT_FALSE(can_cast_zone_map(decimal64, std::make_shared<DataTypeInt64>()));

    // Narrowing directions cannot produce a sound envelope and refuse zone-map casting; the
    // data path still narrows for narrowed variant subpaths through the generic cast.
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeInt64>(),
                                   std::make_shared<DataTypeInt16>()));
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeFloat64>(),
                                   std::make_shared<DataTypeFloat32>()));
    EXPECT_FALSE(can_cast_zone_map(decimal64, decimal32));
    // A scale or integer-digit shrink refuses even when the physical width grows.
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeDecimal64>(18, 4),
                                   std::make_shared<DataTypeDecimal128>(20, 3)));
    EXPECT_FALSE(can_cast_zone_map(std::make_shared<DataTypeDecimal64>(18, 4),
                                   std::make_shared<DataTypeDecimal128>(10, 6)));
}

TEST(CastColumnIteratorTest, FloatAndDoubleCastsUseTargetTypedZoneMaps) {
    auto float_type = std::make_shared<DataTypeFloat32>();
    auto double_type = std::make_shared<DataTypeFloat64>();
    CastedZoneMaps widening_reader(float_type, double_type, make_zone_map<TYPE_FLOAT>(-5.0F, 5.0F),
                                   std::vector<ZoneMap> {make_zone_map<TYPE_FLOAT>(-5.0F, -1.0F),
                                                         make_zone_map<TYPE_FLOAT>(2.0F, 5.0F)});

    const ZoneMap& widening_zone_map = widening_reader.segment_zone_map();
    EXPECT_EQ(widening_zone_map.min_value.get_type(), TYPE_DOUBLE);
    EXPECT_EQ(widening_zone_map.max_value.get_type(), TYPE_DOUBLE);
    EXPECT_DOUBLE_EQ(widening_zone_map.min_value.get<TYPE_DOUBLE>(), -5.0);
    EXPECT_DOUBLE_EQ(widening_zone_map.max_value.get<TYPE_DOUBLE>(), 5.0);

    RowRanges ranges = RowRanges::create_single(20);
    auto eq_two = make_numeric_predicate<TYPE_DOUBLE, PredicateType::EQ>(double_type, 2.0);
    ASSERT_TRUE(evaluate_page_row_ranges(widening_reader.iterator(), eq_two.get(), nullptr, &ranges)
                        .ok());
    expect_pages(ranges, {1});
}

TEST(CastColumnIteratorTest, DecimalWideningRescalesEndpoints) {
    auto storage_type = std::make_shared<DataTypeDecimal32>(5, 1);
    auto target_type = std::make_shared<DataTypeDecimal64>(10, 2);
    CastedZoneMaps reader(
            storage_type, target_type, make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(23)),
            std::vector<ZoneMap> {make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
                                  make_zone_map<TYPE_DECIMAL32>(Decimal32(23), Decimal32(23))});

    // 1.2 and 2.3 at scale 1 become 120 and 230 at scale 2.
    const ZoneMap& segment_zone_map = reader.segment_zone_map();
    EXPECT_EQ(segment_zone_map.min_value.get_type(), TYPE_DECIMAL64);
    EXPECT_EQ(segment_zone_map.max_value.get_type(), TYPE_DECIMAL64);
    EXPECT_EQ(segment_zone_map.min_value.get<TYPE_DECIMAL64>(), Decimal64(120));
    EXPECT_EQ(segment_zone_map.max_value.get<TYPE_DECIMAL64>(), Decimal64(230));

    auto eq_one_point_two =
            make_numeric_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type, Decimal64(120));
    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(
            evaluate_page_row_ranges(reader.iterator(), eq_one_point_two.get(), nullptr, &ranges)
                    .ok());
    expect_pages(ranges, {0});
}

TEST(CastColumnIteratorTest, GenericDeleteZoneMapRequiresEveryCastedValueToMatch) {
    auto storage_type = std::make_shared<DataTypeDecimal32>(5, 1);
    auto target_type = std::make_shared<DataTypeDecimal64>(10, 2);
    ZoneMap page_with_null = make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12));
    page_with_null.has_null = true;
    CastedZoneMaps reader(
            storage_type, target_type, make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
            std::vector<ZoneMap> {make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
                                  std::move(page_with_null)});

    // The fully valid page is provably covered by the delete condition; the nullable page is
    // retained because its NULL rows never satisfy the delete condition.
    auto eq_one_point_two =
            make_numeric_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type, Decimal64(120));
    std::vector<std::shared_ptr<const ColumnPredicate>> delete_predicates {
            make_numeric_column_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type,
                                                                             Decimal64(120), true)};
    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), eq_one_point_two.get(),
                                         &delete_predicates, &ranges)
                        .ok());
    expect_pages(ranges, {1});
}

TEST(CastColumnIteratorTest, WrapperOnlyDifferenceKeepsEndpointValues) {
    auto storage_type = std::make_shared<DataTypeString>();
    auto target_type = make_nullable(std::make_shared<DataTypeString>());
    ZoneMap zone_map;
    zone_map.min_value = Field::create_field<TYPE_STRING>(String("apple"));
    zone_map.max_value = Field::create_field<TYPE_STRING>(String("pear"));
    zone_map.has_not_null = true;
    CastedZoneMaps reader(storage_type, target_type, zone_map, std::vector<ZoneMap> {zone_map});

    const ZoneMap& target_zone_map = reader.segment_zone_map();
    EXPECT_EQ(target_zone_map.min_value.get<TYPE_STRING>(), "apple");
    EXPECT_EQ(target_zone_map.max_value.get<TYPE_STRING>(), "pear");
    EXPECT_FALSE(target_zone_map.has_null);
    EXPECT_TRUE(target_zone_map.has_not_null);
}

TEST(CastColumnIteratorTest, FloatingSpecialValuesFallBackConservatively) {
    auto storage_type = std::make_shared<DataTypeFloat32>();
    auto target_type = std::make_shared<DataTypeFloat64>();
    ZoneMap special_zone_map = make_zone_map<TYPE_FLOAT>(-1.0F, 1.0F);
    special_zone_map.has_negative_inf = true;
    special_zone_map.has_positive_inf = true;
    special_zone_map.has_nan = true;
    ZoneMap special_page_zone_map = special_zone_map;
    CastedZoneMaps reader(storage_type, target_type, std::move(special_zone_map),
                          std::vector<ZoneMap> {std::move(special_page_zone_map)});

    const ZoneMap& target_zone_map = reader.segment_zone_map();
    EXPECT_TRUE(target_zone_map.pass_all);
    EXPECT_TRUE(target_zone_map.has_null);
    EXPECT_TRUE(target_zone_map.has_not_null);
    EXPECT_FALSE(target_zone_map.has_negative_inf);
    EXPECT_FALSE(target_zone_map.has_positive_inf);
    EXPECT_FALSE(target_zone_map.has_nan);

    auto eq_zero = make_numeric_predicate<TYPE_DOUBLE, PredicateType::EQ>(target_type, 0.0);
    RowRanges ranges = RowRanges::create_single(10);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.iterator(), eq_zero.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {0});
}

} // namespace
} // namespace doris::segment_v2
