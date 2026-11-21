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

// A short-circuit point query reads its row from the row store, or from the column store by row
// id, so the virtual columns of the scan are computed from the row that was read.
suite("test_point_query_virtual_column") {
    sql "set experimental_enable_virtual_slot_for_cse = true"

    // The row store holds every column.
    sql "DROP TABLE IF EXISTS point_query_virtual_column_full"
    sql """
        CREATE TABLE point_query_virtual_column_full (
            id INT NOT NULL,
            v INT NOT NULL,
            w INT NOT NULL,
            arr ARRAY<INT> NOT NULL
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "store_row_column" = "true"
        )
    """
    sql """
        INSERT INTO point_query_virtual_column_full VALUES
            (1, 10, 1, [1, 2]), (5, 700, 2, [3, 4]), (9, 3, 3, [])
    """

    // The row store holds id and w: v and arr, which the virtual column is computed from, are
    // read from the column store.
    sql "DROP TABLE IF EXISTS point_query_virtual_column_partial"
    sql """
        CREATE TABLE point_query_virtual_column_partial (
            id INT NOT NULL,
            v INT NOT NULL,
            w INT NOT NULL,
            arr ARRAY<INT> NOT NULL
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "row_store_columns" = "id,w"
        )
    """
    sql """
        INSERT INTO point_query_virtual_column_partial VALUES
            (1, 10, 1, [1, 2]), (5, 700, 2, [3, 4]), (9, 3, 3, [])
    """

    explain {
        sql """
            SELECT abs(v - 500) * 3 + 1, (abs(v - 500) * 3 + 1) * 2
            FROM point_query_virtual_column_full WHERE id = 5
        """
        verbose true
        contains "SHORT-CIRCUIT"
        contains "__DORIS_VIRTUAL_COL__"
    }
    qt_full_row_store """
        SELECT abs(v - 500) * 3 + 1, (abs(v - 500) * 3 + 1) * 2
        FROM point_query_virtual_column_full WHERE id = 5
    """

    explain {
        sql """
            SELECT abs(v - 500) * 3 + 1, (abs(v - 500) * 3 + 1) * 2
            FROM point_query_virtual_column_partial WHERE id = 5
        """
        verbose true
        contains "SHORT-CIRCUIT"
        contains "__DORIS_VIRTUAL_COL__"
    }
    qt_partial_row_store """
        SELECT abs(v - 500) * 3 + 1, (abs(v - 500) * 3 + 1) * 2
        FROM point_query_virtual_column_partial WHERE id = 5
    """

    // A lambda captures the virtual column.
    explain {
        sql """
            SELECT array_map(x -> x + abs(v - 500), arr), abs(v - 500) + 1, abs(v - 500) + 2
            FROM point_query_virtual_column_full WHERE id = 5
        """
        verbose true
        contains "SHORT-CIRCUIT"
        contains "__DORIS_VIRTUAL_COL__"
    }
    qt_full_row_store_lambda """
        SELECT array_map(x -> x + abs(v - 500), arr), abs(v - 500) + 1, abs(v - 500) + 2
        FROM point_query_virtual_column_full WHERE id = 5
    """
    qt_partial_row_store_lambda """
        SELECT array_map(x -> x + abs(v - 500), arr), abs(v - 500) + 1, abs(v - 500) + 2
        FROM point_query_virtual_column_partial WHERE id = 5
    """
}
