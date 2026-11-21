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

// A key-ordered TopN (ORDER BY key LIMIT n) merges the overlapping segments of a rowset: every
// segment fills a block of its own, and the merged rows are copied into the block of the scan.
// The values of a virtual column have to be copied with them, like those of a stored column.
//
// Layout: the MemTable.need_flush debug point flushes one segment per inserted block (batch_size
// 500, 2000 rows, so 4 segments), and the NULL keys in every block make the key ranges of the
// segments overlap.
suite("test_topn_virtual_column_overlapping_segments", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_topn_virtual_column_ovlp_dup"
    sql """
        CREATE TABLE test_topn_virtual_column_ovlp_dup (
            k BIGINT,
            v INT NOT NULL
        ) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1', 'disable_auto_compaction' = 'true')
    """
    sql "DROP TABLE IF EXISTS test_topn_virtual_column_ovlp_mow"
    sql """
        CREATE TABLE test_topn_virtual_column_ovlp_mow (
            k BIGINT,
            v INT NOT NULL
        ) UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1', 'disable_auto_compaction' = 'true',
                    'enable_unique_key_merge_on_write' = 'true')
    """

    try {
        GetDebugPoint().enableDebugPointForAllBEs("MemTable.need_flush")
        sql "SET batch_size = 500"
        sql """
            INSERT INTO test_topn_virtual_column_ovlp_dup
            SELECT if(number % 20 = 0, NULL, number), number % 7 - 3
            FROM numbers('number' = '2000')
        """
        sql """
            INSERT INTO test_topn_virtual_column_ovlp_mow
            SELECT if(number % 20 = 0, NULL, number), number % 7 - 3
            FROM numbers('number' = '2000')
        """
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs("MemTable.need_flush")
    }

    // The test is void unless the rowset really has several overlapping segments.
    for (def tbl : ["test_topn_virtual_column_ovlp_dup", "test_topn_virtual_column_ovlp_mow"]) {
        def tablets = sql_return_maparray("SHOW TABLETS FROM ${tbl}")
        def (code, out, err) = curl("GET", tablets[0].MetaUrl)
        assertEquals(0, code)
        def jsonMeta = parseJson(out.trim())
        def hasMergeLayout = jsonMeta.rs_metas.any { meta ->
            meta.segments_overlap_pb == "OVERLAPPING" && meta.num_segments > 1
        }
        assertTrue(hasMergeLayout,
                "expected an OVERLAPPING rowset with num_segments > 1 in ${tbl}, "
                        + "check the MemTable.need_flush debug point")
    }

    // abs(v) + 1 is read by the filter and the output, so it becomes a virtual column.
    sql "SET experimental_enable_virtual_slot_for_cse = true"
    // Read the TopN in the scan, without the lazy materialization above it. The variable below is
    // randomized in fuzzy runs and gates the key-ordered read of the storage layer.
    sql "SET topn_lazy_materialization_threshold = -1"
    sql "SET enable_segment_limit_pushdown = true"

    explain {
        sql """
            SELECT k, abs(v) + 1 FROM test_topn_virtual_column_ovlp_dup
            WHERE abs(v) + 1 > 1 AND k IS NOT NULL ORDER BY k LIMIT 10
        """
        verbose true
        contains "__DORIS_VIRTUAL_COL__"
    }
    qt_dup_asc """
        SELECT k, abs(v) + 1 FROM test_topn_virtual_column_ovlp_dup
        WHERE abs(v) + 1 > 1 AND k IS NOT NULL ORDER BY k LIMIT 10
    """
    qt_dup_desc """
        SELECT k, abs(v) + 1 FROM test_topn_virtual_column_ovlp_dup
        WHERE abs(v) + 1 > 1 AND k IS NOT NULL ORDER BY k DESC LIMIT 10
    """
    qt_mow_asc """
        SELECT k, abs(v) + 1 FROM test_topn_virtual_column_ovlp_mow
        WHERE abs(v) + 1 > 1 AND k IS NOT NULL ORDER BY k LIMIT 10
    """
    qt_mow_desc """
        SELECT k, abs(v) + 1 FROM test_topn_virtual_column_ovlp_mow
        WHERE abs(v) + 1 > 1 AND k IS NOT NULL ORDER BY k DESC LIMIT 10
    """
}
