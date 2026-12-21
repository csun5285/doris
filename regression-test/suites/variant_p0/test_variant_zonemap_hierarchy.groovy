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

suite("test_variant_zonemap_hierarchy", "p0") {
    // Case 1: Segment-level ZoneMap on typed VARIANT where physical scalar leaf v.b is all-NULL
    // while child subcolumn v.b.c is non-NULL (single INSERT).
    sql "DROP TABLE IF EXISTS test_variant_zm_typed"
    sql """
        CREATE TABLE test_variant_zm_typed (
            k INT,
            v VARIANT<'b': INT>
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_zm_typed VALUES
            (1, '{"b": "not_an_int"}'),
            (2, '{"b": {"c": 456}}')
    """
    order_qt_typed_all "SELECT k, v['b'] FROM test_variant_zm_typed ORDER BY k"
    order_qt_typed_is_not_null "SELECT k, v['b'] FROM test_variant_zm_typed WHERE v['b'] IS NOT NULL ORDER BY k"
    order_qt_typed_is_null "SELECT k, v['b'] FROM test_variant_zm_typed WHERE v['b'] IS NULL ORDER BY k"
    order_qt_typed_is_not_null_compound "SELECT k, v['b'] FROM test_variant_zm_typed WHERE v['b'] IS NOT NULL AND k > 0 ORDER BY k"

    // Case 2: Segment-level ZoneMap on untyped VARIANT after DELETE + full compaction leaves
    // physical scalar leaf v.b all-NULL while child v.b.c remains non-NULL.
    sql "DROP TABLE IF EXISTS test_variant_zm_untyped_compact"
    sql """
        CREATE TABLE test_variant_zm_untyped_compact (
            k INT,
            v VARIANT
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """ INSERT INTO test_variant_zm_untyped_compact VALUES (1, '{"b": 123}') """
    sql """ INSERT INTO test_variant_zm_untyped_compact VALUES (2, '{"b": {"c": 456}}') """
    sql "DELETE FROM test_variant_zm_untyped_compact WHERE k = 1"
    trigger_and_wait_compaction("test_variant_zm_untyped_compact", "full")

    order_qt_compact_all "SELECT k, v['b'] FROM test_variant_zm_untyped_compact ORDER BY k"
    order_qt_compact_is_not_null "SELECT k, v['b'] FROM test_variant_zm_untyped_compact WHERE v['b'] IS NOT NULL ORDER BY k"
    order_qt_compact_is_null "SELECT k, v['b'] FROM test_variant_zm_untyped_compact WHERE v['b'] IS NULL ORDER BY k"

    // Case 3a: Page-level ZoneMap on untyped VARIANT (single INSERT).
    // 8192 BIGINT values fill the first 64KB Bitshuffle data page on scalar leaf v.b;
    // the trailing 100 rows {"b": {"c": 456}} land in a second all-NULL page of v.b.
    sql "DROP TABLE IF EXISTS test_variant_zm_page_untyped"
    sql """
        CREATE TABLE test_variant_zm_page_untyped (
            k INT,
            v VARIANT
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_zm_page_untyped
        SELECT number + 1 AS k,
               IF(number < 8192, CONCAT('{"b": ', number + 1, '}'), '{"b": {"c": 456}}') AS v
        FROM numbers("number" = "8292")
    """
    qt_page_untyped_total "SELECT COUNT(*) FROM test_variant_zm_page_untyped"
    qt_page_untyped_is_not_null "SELECT COUNT(*) FROM test_variant_zm_page_untyped WHERE v['b'] IS NOT NULL"
    qt_page_untyped_is_null "SELECT COUNT(*) FROM test_variant_zm_page_untyped WHERE v['b'] IS NULL"

    // Case 3b: Page-level ZoneMap on typed VARIANT<'b': INT> (single INSERT).
    // 16384 INT values fill the first 64KB Bitshuffle data page on scalar leaf v.b;
    // the trailing 100 rows {"b": {"c": 456}} land in a second all-NULL page of v.b.
    sql "DROP TABLE IF EXISTS test_variant_zm_page_typed"
    sql """
        CREATE TABLE test_variant_zm_page_typed (
            k INT,
            v VARIANT<'b': INT>
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_zm_page_typed
        SELECT number + 1 AS k,
               IF(number < 16384, CONCAT('{"b": ', number + 1, '}'), '{"b": {"c": 456}}') AS v
        FROM numbers("number" = "16484")
    """
    qt_page_typed_total "SELECT COUNT(*) FROM test_variant_zm_page_typed"
    qt_page_typed_is_not_null "SELECT COUNT(*) FROM test_variant_zm_page_typed WHERE v['b'] IS NOT NULL"
    qt_page_typed_is_null "SELECT COUNT(*) FROM test_variant_zm_page_typed WHERE v['b'] IS NULL"

    // Case 4 & 5: Storage-layer agg pushdown on hierarchical VARIANT NOT NULL
    // (COUNT(v['b']) and MIX: MIN(k), COUNT(v['b'])).
    sql "DROP TABLE IF EXISTS test_variant_zm_agg_typed_nn"
    sql """
        CREATE TABLE test_variant_zm_agg_typed_nn (
            k INT NOT NULL,
            v VARIANT<'b': INT> NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_zm_agg_typed_nn VALUES
            (1, '{"b": "not_an_int"}'),
            (2, '{"b": {"c": 456}}')
    """
    qt_agg_typed_count "SELECT COUNT(v['b']) FROM test_variant_zm_agg_typed_nn"
    qt_agg_typed_count_star "SELECT COUNT(*), COUNT(v) FROM test_variant_zm_agg_typed_nn"
    qt_agg_typed_mix "SELECT MIN(k), COUNT(v['b']) FROM test_variant_zm_agg_typed_nn"

    // Case 6: Storage-layer agg pushdown on pure-leaf VARIANT NOT NULL
    // (COUNT(v['b']) and MIX: MIN(k), COUNT(v['b']), plus pure-leaf ZoneMap sanity check).
    sql "DROP TABLE IF EXISTS test_variant_zm_agg_leaf_nn"
    sql """
        CREATE TABLE test_variant_zm_agg_leaf_nn (
            k INT NOT NULL,
            v VARIANT NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_variant_zm_agg_leaf_nn VALUES
            (1, '{"b": 10}'),
            (2, '{"b": 20}'),
            (3, '{"c": 30}')
    """
    qt_agg_leaf_count "SELECT COUNT(v['b']) FROM test_variant_zm_agg_leaf_nn"
    qt_agg_leaf_count_star "SELECT COUNT(*), COUNT(v) FROM test_variant_zm_agg_leaf_nn"
    qt_agg_leaf_mix "SELECT MIN(k), COUNT(v['b']) FROM test_variant_zm_agg_leaf_nn"
    order_qt_leaf_is_not_null "SELECT k, v['b'] FROM test_variant_zm_agg_leaf_nn WHERE v['b'] IS NOT NULL ORDER BY k"
    order_qt_leaf_gt_miss "SELECT k, v['b'] FROM test_variant_zm_agg_leaf_nn WHERE CAST(v['b'] AS BIGINT) > 100 ORDER BY k"
}
