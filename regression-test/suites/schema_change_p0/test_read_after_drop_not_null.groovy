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

// Dropping a NOT NULL constraint keeps the old segments as they are (a linked schema change), so
// they are read as a nullable column although they store no null map.
suite("test_read_after_drop_not_null") {
    sql """ DROP TABLE IF EXISTS test_read_after_drop_not_null """
    sql """
        CREATE TABLE test_read_after_drop_not_null (
            k INT NOT NULL,
            c_int INT NOT NULL,
            c_str VARCHAR(20) NOT NULL,
            c_dt DATETIMEV2(3) NOT NULL,
            c_arr ARRAY<INT> NOT NULL
        ) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "light_schema_change" = "true",
            "disable_auto_compaction" = "true",
            "bloom_filter_columns" = "c_int"
        )
    """
    sql """
        INSERT INTO test_read_after_drop_not_null VALUES
            (1, 10, 'a', '2024-01-02 03:04:05.001', [1, 2]),
            (2, 20, 'b', '2024-01-02 03:04:05.002', []),
            (3, 30, 'a', '2024-01-02 03:04:05.003', [3])
    """

    for (def column : ["c_int INT", "c_str VARCHAR(20)", "c_dt DATETIMEV2(3)", "c_arr ARRAY<INT>"]) {
        sql """ ALTER TABLE test_read_after_drop_not_null MODIFY COLUMN ${column} NULL """
        waitForSchemaChangeDone {
            sql """ SHOW ALTER TABLE COLUMN WHERE TableName='test_read_after_drop_not_null' ORDER BY CreateTime DESC LIMIT 1 """
            time 600
        }
    }
    sql """ INSERT INTO test_read_after_drop_not_null VALUES (4, NULL, NULL, NULL, NULL) """

    // IS NULL reads only the null map, which the first segment does not have.
    explain {
        sql "SELECT k, c_int IS NULL FROM test_read_after_drop_not_null"
        contains "c_int.NULL"
    }
    order_qt_project_is_null """
        SELECT k, c_int IS NULL, c_str IS NULL, c_dt IS NULL, c_arr IS NULL
        FROM test_read_after_drop_not_null ORDER BY k
    """
    order_qt_filter_is_null """
        SELECT k FROM test_read_after_drop_not_null WHERE c_int IS NULL OR k = 2 ORDER BY k
    """
    order_qt_filter_is_not_null """
        SELECT k FROM test_read_after_drop_not_null WHERE c_str IS NOT NULL ORDER BY k
    """

    // The values and the predicates on them.
    order_qt_values """ SELECT * FROM test_read_after_drop_not_null ORDER BY k """
    order_qt_int_eq """ SELECT k, c_int FROM test_read_after_drop_not_null WHERE c_int = 20 ORDER BY k """
    order_qt_int_absent """ SELECT k FROM test_read_after_drop_not_null WHERE c_int = 25 ORDER BY k """
    order_qt_str_eq """ SELECT k, c_str FROM test_read_after_drop_not_null WHERE c_str = 'a' ORDER BY k """
    order_qt_dt_range """
        SELECT k, c_dt FROM test_read_after_drop_not_null
        WHERE c_dt > '2024-01-02 03:04:05.001' ORDER BY k
    """
    order_qt_minmax """
        SELECT MIN(c_int), MAX(c_int), COUNT(c_int), COUNT(*) FROM test_read_after_drop_not_null
    """
}
