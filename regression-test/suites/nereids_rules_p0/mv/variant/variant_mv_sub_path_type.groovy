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

// A materialized view that casts a VARIANT sub path to one type holds other values than a query that
// casts it to another type wants, such as 7 for '007', and must not answer that query.
suite("variant_mv_sub_path_type") {
    String db = context.config.getDbNameByFile(context.file)
    sql "use ${db}"

    sql "DROP MATERIALIZED VIEW IF EXISTS variant_mv_sub_path_type_mv"
    sql "DROP TABLE IF EXISTS variant_mv_sub_path_type"
    sql """
        CREATE TABLE variant_mv_sub_path_type (k INT, v VARIANT)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """INSERT INTO variant_mv_sub_path_type VALUES
        (1, parse_to_variant('{"a": "12"}')), (2, parse_to_variant('{"a": "abc"}')),
        (3, parse_to_variant('{"a": "007"}')), (4, parse_to_variant('{"b": 1}')),
        (5, parse_to_variant('{"a": "5000000000"}'))"""
    sql "sync"

    def queries = [
        "int_out"    : "select k, cast(v['a'] as int) from variant_mv_sub_path_type",
        "int_expr"   : "select k, cast(v['a'] as int) + 1 from variant_mv_sub_path_type",
        "int_pred"   : "select k from variant_mv_sub_path_type where cast(v['a'] as int) > 7",
        "string_out" : "select k, cast(v['a'] as string) from variant_mv_sub_path_type",
        "string_expr": "select k, length(cast(v['a'] as string)) from variant_mv_sub_path_type",
        "string_pred": "select k from variant_mv_sub_path_type where cast(v['a'] as string) = '007'",
        "bigint_expr": "select k, cast(v['a'] as bigint) + 1 from variant_mv_sub_path_type",
        "bigint_pred": "select k from variant_mv_sub_path_type where cast(v['a'] as bigint) > 7",
        "string_agg" : "select cast(v['a'] as string), count(*) from variant_mv_sub_path_type group by 1",
        "bare_out"   : "select k, v['a'] from variant_mv_sub_path_type"
    ]
    def check = { String name, String definition, List<String> rewritten ->
        create_async_mv(db, "variant_mv_sub_path_type_mv", definition)
        for (def query : queries) {
            "order_qt_${name}_${query.key}"(query.value)
            if (rewritten.contains(query.key)) {
                mv_rewrite_success_without_check_chosen(query.value, "variant_mv_sub_path_type_mv")
            } else {
                mv_rewrite_fail(query.value, "variant_mv_sub_path_type_mv")
            }
        }
        sql "DROP MATERIALIZED VIEW IF EXISTS variant_mv_sub_path_type_mv"
    }

    for (def query : queries) {
        "order_qt_no_mv_${query.key}"(query.value)
    }
    check("int_mv", "select k, cast(v['a'] as int) x from variant_mv_sub_path_type",
            ["int_out", "int_expr", "int_pred"])
    check("filter_mv", "select k, v from variant_mv_sub_path_type where cast(v['a'] as int) > 7", ["int_pred"])
    // Every type can be read from the VARIANT value itself.
    check("sub_path_mv", "select k, v['a'] x from variant_mv_sub_path_type", queries.keySet().toList())
    check("variant_mv", "select k, v from variant_mv_sub_path_type", queries.keySet().toList())
}
