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

// A common subexpression that is pushed into the scan as a virtual column is computed once per
// batch: before the first conjunct that reads it for every row, or after filtering.
suite("virtual_slot_materialize_once") {
    sql "set experimental_enable_virtual_slot_for_cse = true"

    sql "DROP TABLE IF EXISTS virtual_slot_materialize_once"
    sql """
        CREATE TABLE virtual_slot_materialize_once (
            id INT NOT NULL,
            v INT NOT NULL,
            s VARCHAR(32) NOT NULL,
            arr ARRAY<INT> NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO virtual_slot_materialize_once VALUES
            (1, -7, '12', [1, 2]),
            (2, 3, 'abc', [3]),
            (3, 40, '7', [4, 5, 6]),
            (4, -25, 'x1', []),
            (5, 9, '300', [7]),
            (6, 0, '45', [8, 9])
    """

    // Two conjuncts and the output read abs(v) + 1.
    explain {
        sql """
            SELECT id, abs(v) + 1 FROM virtual_slot_materialize_once
            WHERE abs(v) + 1 > 3 AND abs(v) + 1 < 30
        """
        verbose true
        contains "__DORIS_VIRTUAL_COL__"
    }
    order_qt_two_conjuncts_and_output """
        SELECT id, abs(v) + 1 FROM virtual_slot_materialize_once
        WHERE abs(v) + 1 > 3 AND abs(v) + 1 < 30
    """

    // A stored-column conjunct filters out every row before the virtual column is needed.
    order_qt_all_rows_filtered_first """
        SELECT id, abs(v) + 1 FROM virtual_slot_materialize_once
        WHERE id + v > 1000 AND abs(v) + 1 > 3 AND abs(v) + 1 < 30
    """

    // (abs(v) + 1) * 2 is a virtual column that reads another one.
    order_qt_nested """
        SELECT id, abs(v) + 1, (abs(v) + 1) * 2 FROM virtual_slot_materialize_once
        WHERE (abs(v) + 1) * 2 > 8 AND abs(v) + 1 < 30
    """

    // The right side of OR is not evaluated when the left side decides every row.
    order_qt_or_right_side """
        SELECT id, abs(v) + 1 FROM virtual_slot_materialize_once
        WHERE (id > 4 OR abs(v) + 1 > 20) AND (id < 0 OR abs(v) + 1 < 30)
    """

    // A lambda captures the virtual column, in the filter and in the output.
    order_qt_lambda_capture """
        SELECT id, array_map(x -> x + abs(v), arr) FROM virtual_slot_materialize_once
        WHERE abs(v) > 2 AND abs(v) < 30 AND array_sum(array_map(x -> x + abs(v), arr)) > 0
    """

    // Only the rows whose s is a number reach the cast. CAST(s AS INT) * 2 is a virtual column
    // that is read below a short-circuit branch only, so it must not be computed for the other
    // rows, where the strict cast fails.
    sql "set short_circuit_evaluation = true"
    sql "set enable_strict_cast = true"
    test {
        sql "SELECT CAST(s AS INT) * 2 FROM virtual_slot_materialize_once"
        exception "parse number fail"
    }
    explain {
        sql """
            SELECT id FROM virtual_slot_materialize_once
            WHERE IF(s REGEXP '^[0-9]+\$', CAST(s AS INT) * 2, id)
                + IF(s REGEXP '^[0-9]+\$', CAST(s AS INT) * 2, v) > 40
        """
        verbose true
        contains "__DORIS_VIRTUAL_COL__2"
    }
    order_qt_short_circuit_branch """
        SELECT id FROM virtual_slot_materialize_once
        WHERE IF(s REGEXP '^[0-9]+\$', CAST(s AS INT) * 2, id)
            + IF(s REGEXP '^[0-9]+\$', CAST(s AS INT) * 2, v) > 40
    """
}
