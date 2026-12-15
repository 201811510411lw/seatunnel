/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.api.common.metrics;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableMetricsTest {
    private JsonNode json(TableMetrics metrics) throws Exception {
        return new ObjectMapper().readTree(metrics.toJson());
    }

    @Test
    void initializesExplicitIdleZerosAndEscapesTableNames() throws Exception {
        TableMetrics metrics = new TableMetrics("source", Arrays.asList("db.a", "db.quoted\""));
        JsonNode payload = json(metrics);
        assertTrue(payload.get("complete").asBoolean());
        assertEquals(2, payload.get("tables").size());
        assertEquals(0, payload.get("tables").get(0).get("rows").asLong());
        assertEquals("db.quoted\"", payload.get("tables").get(1).get("table").asText());
        metrics.record("db.a", 17);
        assertEquals(1, json(metrics).get("tables").get(0).get("rows").asLong());
        assertEquals(17, json(metrics).get("tables").get(0).get("bytes").asLong());
    }

    @Test
    void rejectsUnknownTablesAndNegativeBytes() throws Exception {
        TableMetrics unknown = new TableMetrics("source", Collections.singletonList("db.a"));
        unknown.record("db.b", 1);
        assertEquals("UNKNOWN_TABLE", json(unknown).get("failureReason").asText());
        assertEquals(0, json(unknown).get("tables").size());
        TableMetrics negative = new TableMetrics("sink", Collections.singletonList("target.a"));
        negative.record("target.a", -1);
        assertEquals("INVALID_BYTES", json(negative).get("failureReason").asText());
    }

    @Test
    void boundsModifiedUtf8GaugePayload() throws Exception {
        String longName = String.join("", Collections.nCopies(400, "表"));
        TableMetrics metrics =
                new TableMetrics(
                        "source",
                        IntStream.range(0, 70)
                                .mapToObj(i -> "db." + longName + i)
                                .collect(Collectors.toList()));
        assertTrue(json(metrics).get("truncated").asBoolean());
        assertEquals(0, json(metrics).get("tables").size());
    }

    @Test
    void byteOverflowPreservesRowsAndMakesBytesUnknown() throws Exception {
        TableMetrics metrics = new TableMetrics("sink", Collections.singletonList("target.a"));
        metrics.record("target.a", Long.MAX_VALUE);
        metrics.record("target.a", 1);
        assertTrue(json(metrics).get("complete").asBoolean());
        assertEquals(2, json(metrics).get("tables").get(0).get("rows").asLong());
        assertTrue(json(metrics).get("tables").get(0).get("bytes").isNull());
    }

    @Test
    void writerReplicaByteOverflowDoesNotInvalidateRowsOrCommitRows() throws Exception {
        TableMetrics first = new TableMetrics("sink", Collections.singletonList("db.a"));
        TableMetrics second = new TableMetrics("sink", Collections.singletonList("db.a"));
        first.enableCommitMetrics("db.a");
        second.enableCommitMetrics("db.a");
        first.record("db.a", Long.MAX_VALUE);
        second.record("db.a", 1);
        first.confirmCommit("db.a", 1, Long.MAX_VALUE, System.currentTimeMillis());
        second.confirmCommit("db.a", 1, 1L, System.currentTimeMillis());
        JsonNode payload =
                new ObjectMapper().readTree(TableMetrics.toJson(Arrays.asList(first, second)));
        assertTrue(payload.get("complete").asBoolean());
        JsonNode table = payload.get("tables").get(0);
        assertEquals(2, table.get("rows").asLong());
        assertEquals(2, table.get("committedRows").asLong());
        assertTrue(table.get("bytes").isNull());
        assertTrue(table.get("committedBytes").isNull());
    }

    @Test
    void retainsLargeCatalogAndRejectsMissingCatalog() throws Exception {
        TableMetrics metrics =
                new TableMetrics(
                        "source",
                        IntStream.range(0, 154)
                                .mapToObj(i -> "db.t" + i)
                                .collect(Collectors.toList()));
        assertTrue(json(metrics).get("complete").asBoolean());
        assertEquals(154, json(metrics).get("tables").size());
        assertFalse(
                json(new TableMetrics("source", Collections.emptyList()))
                        .get("complete")
                        .asBoolean());
    }

    @Test
    void aggregatesActualWriterReplicasAndFailsClosed() throws Exception {
        TableMetrics a = new TableMetrics("sink", Collections.singletonList("target.merged"));
        TableMetrics b = new TableMetrics("sink", Collections.singletonList("target.merged"));
        a.record("target.merged", 3);
        b.record("target.merged", 4);
        JsonNode payload = new ObjectMapper().readTree(TableMetrics.toJson(Arrays.asList(a, b)));
        assertEquals(1, payload.get("tables").size());
        assertEquals(2, payload.get("tables").get(0).get("rows").asLong());
        assertEquals(7, payload.get("tables").get(0).get("bytes").asLong());
        b.record("unknown", 1);
        assertFalse(
                new ObjectMapper()
                        .readTree(TableMetrics.toJson(Arrays.asList(a, b)))
                        .get("complete")
                        .asBoolean());
    }

    @Test
    void unknownBytesStayUnknownWithoutLosingRows() throws Exception {
        TableMetrics metrics = new TableMetrics("sink", Collections.singletonList("target.a"));
        metrics.record("target.a", null);
        metrics.record("target.a", 5);
        assertTrue(json(metrics).get("tables").get(0).get("bytes").isNull());
        assertEquals(2, json(metrics).get("tables").get(0).get("rows").asLong());
    }

    @Test
    void startsNewAttemptAtZeroAndIsThreadSafe() throws Exception {
        TableMetrics metrics = new TableMetrics("sink", Collections.singletonList("target.a"));
        IntStream.range(0, 10000).parallel().forEach(i -> metrics.record("target.a", 2));
        assertEquals(10000, json(metrics).get("tables").get(0).get("rows").asLong());
        assertEquals(20000, json(metrics).get("tables").get(0).get("bytes").asLong());
        assertEquals(
                0,
                json(new TableMetrics("sink", Collections.singletonList("target.a")))
                        .get("tables")
                        .get(0)
                        .get("rows")
                        .asLong());
    }

    @Test
    void usesOfficialRowSizeWithoutReusingMutableRowCache() {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"中文", 7});
        assertEquals(Long.valueOf(6), TableMetrics.payloadBytes(row));
        assertEquals(6, row.getBytesSize());
        row.setField(0, "中文测试");
        assertEquals(Long.valueOf(8), TableMetrics.payloadBytes(row));
        assertEquals(
                Long.valueOf(4), TableMetrics.payloadBytes(new SeaTunnelRow(new Object[] {7})));
        assertNull(TableMetrics.payloadBytes(null));
    }

    @Test
    void officialSizeOverflowOnlyMakesBytesUnavailable() throws Exception {
        byte[] oneMib = new byte[1024 * 1024];
        Object[] repeated = new Object[4097];
        Arrays.fill(repeated, oneMib);
        Long bytes = TableMetrics.payloadBytes(new SeaTunnelRow(repeated));
        assertNull(bytes);
        TableMetrics metrics = new TableMetrics("source", Collections.singletonList("db.a"));
        metrics.record("db.a", bytes);
        JsonNode table = json(metrics).get("tables").get(0);
        assertEquals(1, table.get("rows").asLong());
        assertTrue(table.get("bytes").isNull());
        assertTrue(table.get("bytesPerSecond").isNull());
    }

    @Test
    void metricDumpBoundUsesModifiedUtf8() {
        assertTrue(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(60000, "a"))));
        assertFalse(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(60001, "a"))));
        assertTrue(
                TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(30000, "\u0000"))));
        assertFalse(
                TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(30001, "\u0000"))));
        assertTrue(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(20000, "中"))));
        assertFalse(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(20001, "中"))));
        assertTrue(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(10000, "😀"))));
        assertFalse(TableMetrics.fitsMetricDump(String.join("", Collections.nCopies(10001, "😀"))));
        assertFalse(TableMetrics.fitsMetricDump(null));
    }

    @Test
    void snapshotsMatchJsonAndKeepUnknownValuesNullable() throws Exception {
        TableMetrics source = new TableMetrics("source", Collections.singletonList("db.a"));
        source.record("db.a", null);
        Map<String, TableMetrics.TableSnapshot> snapshots =
                TableMetrics.snapshot(Collections.singletonList(source));
        TableMetrics.TableSnapshot snapshot = snapshots.get("source\u0000db.a");
        JsonNode table = json(source).get("tables").get(0);
        assertEquals(Long.valueOf(table.get("rows").asLong()), snapshot.getRows());
        assertNull(snapshot.getBytes());
        assertNull(snapshot.getBytesPerSecond());
        assertEquals("UNAVAILABLE", snapshot.getCommitStatus());
        assertTrue(table.get("bytes").isNull());
        assertTrue(table.get("committedRows").isNull());
        assertTrue(Double.isFinite(snapshot.getQps()));
        assertEquals("SEATUNNEL_ROW_SIZE_V1", table.get("byteSemantics").asText());
        assertEquals(snapshot.getRows(), source.snapshot("db.a").getRows());
        assertEquals(
                snapshot.getRows(),
                TableMetrics.snapshot(Collections.singletonList(source), "source", "db.a")
                        .getRows());
        assertNull(source.snapshot("missing"));
        assertEquals(Collections.singleton("db.a"), source.tables());
    }

    @Test
    void snapshotCatalogIsIndependentOfSerializationLimit() {
        TableMetrics failed = new TableMetrics("source", Collections.singletonList("db.a"));
        failed.record("missing", 1);
        assertTrue(TableMetrics.snapshot(Collections.singletonList(failed)).isEmpty());
        assertTrue(failed.tables().isEmpty());
        assertNull(failed.snapshot("db.a"));
        String longName = String.join("", Collections.nCopies(400, "表"));
        TableMetrics oversized =
                new TableMetrics(
                        "source",
                        IntStream.range(0, 70)
                                .mapToObj(i -> longName + i)
                                .collect(Collectors.toList()));
        assertEquals(70, TableMetrics.snapshot(Collections.singletonList(oversized)).size());
    }

    @Test
    void commitProofIsMonotonicDeduplicatedAndExpires() throws Exception {
        TableMetrics metrics = new TableMetrics("sink", Collections.singletonList("db.a"));
        metrics.enableCommitMetrics("db.a");
        metrics.record("db.a", 8);
        long now = System.currentTimeMillis();
        metrics.confirmCommit("db.a", 1, 8L, now);
        Thread.sleep(5);
        TableMetrics.TableSnapshot first = metrics.snapshot("db.a");
        metrics.confirmCommit("db.a", 1, 8L, now);
        assertEquals(first.getCommittedRows(), metrics.snapshot("db.a").getCommittedRows());
        assertTrue(metrics.snapshot("db.a").getCommittedQps() <= first.getCommittedQps());
        metrics.confirmCommit("db.a", 2, 8L, now);
        assertEquals("UNAVAILABLE", metrics.snapshot("db.a").getCommitStatus());
        metrics.confirmCommit("db.a", 1, 8L, now - 31_000);
        assertEquals("UNAVAILABLE", metrics.snapshot("db.a").getCommitStatus());
        metrics.confirmCommit("db.a", 1, 8L, System.currentTimeMillis());
        assertEquals("AVAILABLE", metrics.snapshot("db.a").getCommitStatus());
    }
}
