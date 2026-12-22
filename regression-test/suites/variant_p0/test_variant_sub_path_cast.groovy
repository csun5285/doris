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

// CAST(v['a'] AS T) reads `v.a` as T directly when every use of the path casts it to T, and as
// VARIANT when the query also uses the bare path. Both have to give the same result, whatever type a
// segment stores for `v.a`, and before and after compaction.
suite("test_variant_sub_path_cast", "p0") {
    sql "set debug_variant_max_subcolumns_count = 100"
    // Queries that differ only in session variables must not share a cached result.
    sql "set enable_sql_cache = false"

    sql "DROP TABLE IF EXISTS test_variant_sub_path_cast"
    sql """
        CREATE TABLE test_variant_sub_path_cast (
            k INT,
            v VARIANT,
            INDEX idx_v (v) USING INVERTED PROPERTIES("parser" = "english")
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    // One segment for each stored type of `v.a`.
    sql """INSERT INTO test_variant_sub_path_cast VALUES
        (1, parse_to_variant('{"a": 12}')), (2, parse_to_variant('{"b": 1}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (3, parse_to_variant('{"a": true}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (4, parse_to_variant('{"a": 1.5}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES
        (5, parse_to_variant('{"a": "12"}')), (6, parse_to_variant('{"a": "[3, 4]"}')),
        (7, parse_to_variant('{"a": "Alice Smith"}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (8, parse_to_variant('{"a": [1, null]}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (9, parse_to_variant('{"a": ["x", null]}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (10, parse_to_variant('{"a": [true, false]}'))"""
    sql """INSERT INTO test_variant_sub_path_cast VALUES (11, parse_to_variant('{"a": {"x": 1}}'))"""

    def targetTypes = ["int", "boolean", "decimal(10, 2)", "string", "date",
                       "array<int>", "array<string>", "array<array<int>>"]
    def checkCasts = { stage ->
        for (def type : targetTypes) {
            def tag = "${stage}_" + type.replaceAll("[^a-z0-9]+", "_")
            "order_qt_${tag}_narrowed"("select k, cast(v['a'] as ${type}) from test_variant_sub_path_cast")
            "order_qt_${tag}_with_bare_use"(
                    "select k, cast(v['a'] as ${type}), v['a'] from test_variant_sub_path_cast")
        }
        "order_qt_${stage}_contains_null"("""
            select k from test_variant_sub_path_cast
            where array_contains(cast(v['a'] as array<string>), null)""")
        "order_qt_${stage}_array_size"("""
            select k, cast(v['a'] as array<int>) from test_variant_sub_path_cast
            where size(cast(v['a'] as array<int>)) > 0""")
    }
    checkCasts("before")

    // The index has to serve a predicate on a cast of the stored strings: without it MATCH fails here.
    sql "set enable_match_without_inverted_index = false"
    order_qt_match_with_bare_use """
        select k, v['a'] from test_variant_sub_path_cast where k = 7 and v['a'] match 'Smith'"""
    order_qt_match_only "select k from test_variant_sub_path_cast where k = 7 and v['a'] match 'Smith'"
    sql "set enable_match_without_inverted_index = true"

    // Compaction keeps null array elements null, so the results stay the same.
    trigger_and_wait_compaction("test_variant_sub_path_cast", "full")
    checkCasts("after")
    order_qt_stored_after "select k, v['a'] from test_variant_sub_path_cast"

    // A cast that depends on the time zone uses the one of the session, also when the column is
    // fetched by row id after a TopN or by a point query.
    sql "set time_zone = 'America/New_York'"
    sql "DROP TABLE IF EXISTS test_variant_sub_path_cast_tz"
    sql """
        CREATE TABLE test_variant_sub_path_cast_tz (k INT, v VARIANT)
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "store_row_column" = "true")
    """
    sql """INSERT INTO test_variant_sub_path_cast_tz VALUES
        (1, parse_to_variant('{"a": "2024-01-02 03:04:05+00:00"}')),
        (2, parse_to_variant('{"a": "2024-01-02 03:04:05"}'))"""
    for (def type : ["datetime", "timestamptz"]) {
        "order_qt_tz_${type}_narrowed"("select k, cast(v['a'] as ${type}) from test_variant_sub_path_cast_tz")
        "order_qt_tz_${type}_with_bare_use"(
                "select k, cast(v['a'] as ${type}), v['a'] from test_variant_sub_path_cast_tz")
        "qt_tz_${type}_topn"(
                "select k, cast(v['a'] as ${type}) from test_variant_sub_path_cast_tz order by k limit 2")
        "qt_tz_${type}_point"("select k, cast(v['a'] as ${type}) from test_variant_sub_path_cast_tz where k = 1")
    }
}
