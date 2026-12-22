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

#include <crc32c/crc32c.h>
#include <gen_cpp/Descriptors_constants.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest.h>

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/runtime_state.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/row_cursor.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/row_ranges.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "util/coding.h"

namespace doris::segment_v2 {
namespace {

constexpr auto kReadTypeTestDir = "./ut_dir/segment_read_type_test";
constexpr int kReadTypeRows = 1000;
constexpr int kReadTypeKeyCid = 0;
constexpr int kReadTypeStringCid = 1;
constexpr int kReadTypeDatetimeCid = 2;
constexpr int kReadTypeDatetimeScale = 3;

// Row r of the datetime column is this base plus r milliseconds, so every value needs its scale.
DateV2Value<DateTimeV2ValueType> read_type_datetime(int row) {
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(2024, 1, 2, 3, 4, 5, row * 1000);
    return value;
}

TColumnAccessPath read_type_null_meta_path(const std::string& column_name) {
    TColumnAccessPath access_path;
    access_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    access_path.__set_type(TAccessPathType::META);
    TMetaAccessPath meta_access_path;
    meta_access_path.__set_path({column_name, ColumnIterator::ACCESS_NULL});
    access_path.__set_meta_access_path(meta_access_path);
    return access_path;
}

template <PredicateType Type>
std::shared_ptr<AndBlockColumnPredicate> read_type_predicate(int32_t ordinal,
                                                             const DataTypePtr& type,
                                                             const Field& value) {
    auto predicate = AndBlockColumnPredicate::create_shared();
    predicate->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(create_comparison_predicate<Type>(
                    ordinal, std::to_string(ordinal), type, value, false)));
    return predicate;
}

} // namespace

// How a segment is read when the requested column type differs from the type it was written with.
class SegmentReadTypeTest : public testing::Test {
protected:
    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(kReadTypeTestDir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(kReadTypeTestDir);
        ASSERT_TRUE(st.ok()) << st;

        // Everything is written NOT NULL.
        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->append_column(*create_int_key(kReadTypeKeyCid, false, true));
        auto string_column = create_string_key(kReadTypeStringCid, false);
        string_column->set_is_key(false);
        _tablet_schema->append_column(*string_column);
        TabletColumn datetime_column;
        datetime_column.set_unique_id(kReadTypeDatetimeCid);
        datetime_column.set_name(std::to_string(kReadTypeDatetimeCid));
        datetime_column.set_type(FieldType::OLAP_FIELD_TYPE_DATETIMEV2);
        datetime_column.set_is_key(false);
        datetime_column.set_is_nullable(false);
        datetime_column.set_length(8);
        datetime_column.set_index_length(8);
        datetime_column.set_precision(18);
        datetime_column.set_frac(kReadTypeDatetimeScale);
        datetime_column.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
        _tablet_schema->append_column(datetime_column);
        _tablet_schema->set_storage_page_size(4096);
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kReadTypeTestDir).ok());
    }

    // Keys are the even numbers, the string column has three distinct values, and the datetime
    // column holds one value per millisecond.
    void write_segment(const std::string& path) {
        io::FileWriterPtr file_writer;
        auto st = io::global_local_filesystem()->create_file(path, &file_writer);
        ASSERT_TRUE(st.ok()) << st;
        VerticalSegmentWriterOptions opts;
        opts.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file_writer.get(), 0, _tablet_schema, nullptr, nullptr,
                                         opts, nullptr);
        st = writer.init();
        ASSERT_TRUE(st.ok()) << st;
        RowCursor row;
        std::vector<Field> fields(_tablet_schema->num_columns(), Field(PrimitiveType::TYPE_NULL));
        st = row.init_scan_key(_tablet_schema, std::move(fields));
        ASSERT_TRUE(st.ok()) << st;
        for (int i = 0; i < kReadTypeRows; ++i) {
            row.mutable_field(kReadTypeKeyCid) = Field::create_field<TYPE_INT>(i * 2);
            row.mutable_field(kReadTypeStringCid) =
                    Field::create_field<TYPE_STRING>("v" + std::to_string(i % 3));
            row.mutable_field(kReadTypeDatetimeCid) =
                    Field::create_field<TYPE_DATETIMEV2>(read_type_datetime(i));
            st = writer.append_row(row);
            ASSERT_TRUE(st.ok()) << st;
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        st = writer.finalize_columns(&index_size);
        ASSERT_TRUE(st.ok()) << st;
        st = writer.finalize_footer(&file_size);
        ASSERT_TRUE(st.ok()) << st;
        st = file_writer->close();
        ASSERT_TRUE(st.ok()) << st;
    }

    // Copy the segment at `from` to `to` with its footer changed by `edit`.
    static void rewrite_footer(const std::string& from, const std::string& to,
                               const std::function<void(SegmentFooterPB*)>& edit) {
        auto fs = io::global_local_filesystem();
        io::FileReaderSPtr file_reader;
        auto st = fs->open_file(from, &file_reader);
        ASSERT_TRUE(st.ok()) << st;
        std::string content(file_reader->size(), '\0');
        size_t bytes_read = 0;
        st = file_reader->read_at(0, Slice(content), &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(bytes_read, content.size());

        // The file ends with the footer, its 4-byte length, its 4-byte checksum and the magic.
        const size_t trailer_size = 8 + k_segment_magic_length;
        const auto* trailer =
                reinterpret_cast<const uint8_t*>(content.data() + content.size() - trailer_size);
        const size_t footer_size = decode_fixed32_le(trailer);
        const size_t data_size = content.size() - trailer_size - footer_size;
        SegmentFooterPB footer;
        ASSERT_TRUE(
                footer.ParseFromArray(content.data() + data_size, static_cast<int>(footer_size)));
        edit(&footer);

        std::string footer_buf;
        ASSERT_TRUE(footer.SerializeToString(&footer_buf));
        faststring fixed_buf;
        put_fixed32_le(&fixed_buf, static_cast<uint32_t>(footer_buf.size()));
        put_fixed32_le(&fixed_buf, crc32c::Crc32c(footer_buf.data(), footer_buf.size()));
        fixed_buf.append(k_segment_magic, k_segment_magic_length);
        std::vector<Slice> slices {Slice(content.data(), data_size), Slice(footer_buf),
                                   Slice(fixed_buf)};
        io::FileWriterPtr file_writer;
        st = fs->create_file(to, &file_writer);
        ASSERT_TRUE(st.ok()) << st;
        st = file_writer->appendv(slices.data(), slices.size());
        ASSERT_TRUE(st.ok()) << st;
        st = file_writer->close();
        ASSERT_TRUE(st.ok()) << st;
    }

    void open_segment(const std::string& path, std::shared_ptr<Segment>* segment) {
        // The segment caches are process-wide, so every opened segment gets its own rowset id.
        static int64_t next_rowset_id = 71874000;
        RowsetId rowset_id;
        rowset_id.init(next_rowset_id++);
        auto st = Segment::open(io::global_local_filesystem(), path, 100, 0, rowset_id,
                                _tablet_schema, io::FileReaderOptions {}, segment);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(kReadTypeRows, (*segment)->num_rows());
    }

    void build_segment(const std::string& name, std::shared_ptr<Segment>* segment) {
        const auto path = std::string(kReadTypeTestDir) + "/" + name + ".dat";
        ASSERT_NO_FATAL_FAILURE(write_segment(path));
        ASSERT_NO_FATAL_FAILURE(open_segment(path, segment));
    }

    // What a linked schema change from NOT NULL to NULL requests from an old segment.
    TabletColumn nullable_column(int32_t cid) const {
        TabletColumn column = _tablet_schema->column(cid);
        column.set_is_nullable(true);
        return column;
    }

    void open_iterator(const std::shared_ptr<Segment>& segment, const TabletColumn& column,
                       const StorageReadOptions& read_options, bool is_predicate_column,
                       ColumnIteratorUPtr* iterator) {
        auto st = segment->new_column_iterator(column, iterator, &read_options);
        ASSERT_TRUE(st.ok()) << st;
        ColumnIteratorOptions iterator_options;
        iterator_options.stats = &_stats;
        iterator_options.file_reader = segment->file_reader().get();
        iterator_options.io_ctx = read_options.io_ctx;
        iterator_options.is_predicate_column = is_predicate_column;
        st = (*iterator)->init(iterator_options);
        ASSERT_TRUE(st.ok()) << st;
    }

    StorageReadOptions query_options() {
        StorageReadOptions read_options(_stats);
        read_options.runtime_state = &_runtime_state;
        read_options.io_ctx.reader_type = ReaderType::READER_QUERY;
        return read_options;
    }

    TabletSchemaSPtr _tablet_schema;
    OlapReaderStatistics _stats;
    RuntimeState _runtime_state;
};

// `SELECT c IS NULL` sends the metadata path `c.NULL`, which puts the iterator into its
// null-map-only mode. The old segment has no null map, so every row must come back not null.
TEST_F(SegmentReadTypeTest, NullMetaPathOnSegmentWrittenNotNull) {
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(build_segment("null_meta_path", &segment));

    for (const int32_t cid : {kReadTypeKeyCid, kReadTypeStringCid, kReadTypeDatetimeCid}) {
        SCOPED_TRACE(cid);
        const TabletColumn column = nullable_column(cid);
        StorageReadOptions read_options = query_options();
        read_options.all_access_paths[column.unique_id()] = {
                read_type_null_meta_path(column.name())};
        ColumnIteratorUPtr iterator;
        ASSERT_NO_FATAL_FAILURE(open_iterator(segment, column, read_options, false, &iterator));

        ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
        MutableColumnPtr values = column.get_vec_type()->create_column();
        size_t rows = 10;
        bool has_null = false;
        auto st = iterator->next_batch(&rows, values, &has_null);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(rows, 10);
        const std::vector<rowid_t> rowids {1, 5, 900};
        st = iterator->read_by_rowids(rowids.data(), rowids.size(), values);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(values->size(), 13);
        EXPECT_FALSE(assert_cast<const ColumnNullable&>(*values).has_null());
    }
}

TEST_F(SegmentReadTypeTest, AddedNullabilityKeepsBloomFilter) {
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(build_segment("bloom_filter", &segment));
    const TabletColumn column = nullable_column(kReadTypeKeyCid);
    ColumnIteratorUPtr iterator;
    ASSERT_NO_FATAL_FAILURE(open_iterator(segment, column, query_options(), true, &iterator));

    // Only even keys were written, so the bloom filter alone can rule out an odd one.
    const auto type = std::make_shared<DataTypeInt32>();
    auto absent =
            read_type_predicate<PredicateType::EQ>(0, type, Field::create_field<TYPE_INT>(1001));
    RowRanges ranges = RowRanges::create_single(kReadTypeRows);
    ASSERT_TRUE(iterator->get_row_ranges_by_bloom_filter(absent.get(), &ranges).ok());
    EXPECT_TRUE(ranges.is_empty());

    auto present =
            read_type_predicate<PredicateType::EQ>(0, type, Field::create_field<TYPE_INT>(1000));
    ranges = RowRanges::create_single(kReadTypeRows);
    ASSERT_TRUE(iterator->get_row_ranges_by_bloom_filter(present.get(), &ranges).ok());
    EXPECT_GT(ranges.count(), 0);
}

TEST_F(SegmentReadTypeTest, AddedNullabilityKeepsDictionary) {
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(build_segment("dictionary", &segment));
    const TabletColumn column = nullable_column(kReadTypeStringCid);
    ColumnIteratorUPtr iterator;
    ASSERT_NO_FATAL_FAILURE(open_iterator(segment, column, query_options(), true, &iterator));
    EXPECT_TRUE(iterator->is_all_dict_encoding());

    // "v11" is inside [v0, v2], so only the dictionary can rule it out.
    auto absent = read_type_predicate<PredicateType::EQ>(0, std::make_shared<DataTypeString>(),
                                                         Field::create_field<TYPE_STRING>("v11"));
    RowRanges ranges = RowRanges::create_single(kReadTypeRows);
    ASSERT_TRUE(iterator->get_row_ranges_by_dict(absent.get(), &ranges).ok());
    EXPECT_TRUE(ranges.is_empty());
}

// The whole segment iterator over the same change: the predicate column is materialized dictionary
// encoded, filtered, and returned as the nullable column the query asked for.
TEST_F(SegmentReadTypeTest, AddedNullabilityFiltersThroughSegmentIterator) {
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(build_segment("segment_iterator", &segment));
    auto read_schema = std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {
            std::make_shared<TabletColumn>(nullable_column(kReadTypeKeyCid)),
            std::make_shared<TabletColumn>(nullable_column(kReadTypeStringCid))});

    StorageReadOptions read_options = query_options();
    auto predicate = create_comparison_predicate<PredicateType::EQ>(
            1, "1", std::make_shared<DataTypeString>(), Field::create_field<TYPE_STRING>("v1"),
            false);
    read_options.column_predicates.push_back(predicate);
    auto block_predicate = AndBlockColumnPredicate::create_shared();
    block_predicate->add_column_predicate(SingleColumnBlockPredicate::create_unique(predicate));
    read_options.col_id_to_predicates.emplace(1, std::move(block_predicate));

    std::unique_ptr<RowwiseIterator> iterator;
    auto st = segment->new_iterator(read_schema, read_options, &iterator);
    ASSERT_TRUE(st.ok()) << st;
    int row = 1;
    while (true) {
        Block block = read_schema->create_read_block();
        st = iterator->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        ASSERT_TRUE(st.ok()) << st;
        const auto& keys = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& strings = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        EXPECT_FALSE(keys.has_null());
        EXPECT_FALSE(strings.has_null());
        const auto& key_values = assert_cast<const ColumnInt32&>(keys.get_nested_column());
        for (size_t i = 0; i < block.rows(); ++i, row += 3) {
            ASSERT_EQ(key_values.get_element(i), row * 2);
            ASSERT_EQ(strings.get_nested_column().get_data_at(i).to_string(), "v1");
        }
    }
    EXPECT_EQ(row, 1000);
}

// Callers such as the partial-update publish threads only handle a Status, so column metadata that
// cannot be read has to come back as one instead of as an exception.
TEST_F(SegmentReadTypeTest, UnreadableColumnMetaIsReportedAsStatus) {
    const auto written = std::string(kReadTypeTestDir) + "/readable_meta.dat";
    const auto broken = std::string(kReadTypeTestDir) + "/unreadable_meta.dat";
    ASSERT_NO_FATAL_FAILURE(write_segment(written));
    ASSERT_NO_FATAL_FAILURE(rewrite_footer(written, broken, [](SegmentFooterPB* footer) {
        footer->mutable_columns(kReadTypeKeyCid)->set_encoding(UNKNOWN_ENCODING);
    }));
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(open_segment(broken, &segment));

    const StorageReadOptions read_options = query_options();
    ColumnIteratorUPtr iterator;
    Status st;
    EXPECT_NO_THROW(st = segment->new_column_iterator(_tablet_schema->column(kReadTypeKeyCid),
                                                      &iterator, &read_options));
    EXPECT_FALSE(st.ok());
}

// Segments written before ColumnMetaPB carried `frac` say only DATETIMEV2. The scale comes from
// the tablet schema, so such a column is not taken for a type change.
TEST_F(SegmentReadTypeTest, MissingDatetimeScaleComesFromTabletSchema) {
    const auto written = std::string(kReadTypeTestDir) + "/datetime_with_scale.dat";
    const auto legacy = std::string(kReadTypeTestDir) + "/datetime_without_scale.dat";
    ASSERT_NO_FATAL_FAILURE(write_segment(written));
    ASSERT_NO_FATAL_FAILURE(rewrite_footer(written, legacy, [](SegmentFooterPB* footer) {
        ASSERT_TRUE(footer->columns(kReadTypeDatetimeCid).has_frac());
        footer->mutable_columns(kReadTypeDatetimeCid)->clear_frac();
        footer->mutable_columns(kReadTypeDatetimeCid)->clear_precision();
    }));
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(open_segment(legacy, &segment));

    const TabletColumn& column = _tablet_schema->column(kReadTypeDatetimeCid);
    const StorageReadOptions read_options = query_options();
    std::shared_ptr<ColumnReader> reader;
    auto st = segment->get_column_reader_for_pruning(column, read_options, &reader);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(reader->get_vec_data_type()->get_scale(), kReadTypeDatetimeScale);

    ColumnIteratorUPtr iterator;
    ASSERT_NO_FATAL_FAILURE(open_iterator(segment, column, read_options, false, &iterator));
    size_t pages = 0;
    ASSERT_TRUE(iterator->get_page_zone_map_count(&pages).ok());
    ASSERT_GT(pages, 0);
    RowRange rows;
    ZoneMap zone_map;
    st = iterator->get_page_zone_map(0, &rows, &zone_map);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(zone_map.max_value.get<TYPE_DATETIMEV2>(),
              read_type_datetime(static_cast<int>(rows.to()) - 1));

    ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
    MutableColumnPtr values = column.get_vec_type()->create_column();
    size_t n = 5;
    st = iterator->next_batch(&n, values);
    ASSERT_TRUE(st.ok()) << st;
    const auto& datetimes = assert_cast<const ColumnDateTimeV2&>(*values);
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(datetimes.get_element(i), read_type_datetime(i));
    }
}

} // namespace doris::segment_v2
