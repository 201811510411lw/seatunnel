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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Attempt-local successful row counters with a bounded, fail-closed REST gauge. */
public final class TableMetrics {
    public static final String GAUGE = "chronoforgeTableMetrics";
    public static final String BYTE_SEMANTICS = "SEATUNNEL_ROW_SIZE_V1";
    public static final int MAX_PAYLOAD = 60000;
    // Leave room for the versioned payload envelope and identity fields added by Flink.
    private static final int PAYLOAD_ENVELOPE_BYTES = 256;
    // Five nonnegative longs of up to 19 characters and four doubles of up to 24.
    private static final int TABLE_NUMERIC_GROWTH_BYTES = 5 * (19 - 1) + 4 * (24 - 3);
    private static final long COMMIT_MAX_AGE_MILLIS = 30_000;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final String direction;
    private final Map<String, Count> counts = new TreeMap<>();
    private final Map<String, CommitCount> commits = new TreeMap<>();
    private String failureReason;

    public TableMetrics(String direction, Collection<String> tables) {
        this.direction = direction;
        if (tables == null || tables.isEmpty()) {
            failureReason = "TABLE_CATALOG_UNAVAILABLE";
            return;
        }
        for (String table : tables) {
            if (table == null || table.trim().isEmpty() || table.length() > 512) {
                failureReason = "INVALID_TABLE_ID";
                counts.clear();
                return;
            }
            counts.put(table, new Count(table));
        }
    }

    public static TableMetrics unavailable(String direction, String reason) {
        TableMetrics metrics = new TableMetrics(direction, Collections.emptyList());
        metrics.failureReason = reason;
        return metrics;
    }

    public static boolean isControl(SeaTunnelRow row) {
        return row.getOptions() != null
                && (row.getOptions().containsKey("schema_change_event")
                        || row.getOptions().containsKey("flush_event"));
    }

    public void record(String table, long bytes) {
        record(table, Long.valueOf(bytes));
    }

    public synchronized void record(String table, Long bytes) {
        if (failureReason != null) return;
        if (table == null) {
            failureReason = "UNKNOWN_TABLE";
            return;
        }
        Count count = counts.get(table);
        if (count == null) {
            failureReason = "UNKNOWN_TABLE";
        } else if (bytes != null && bytes < 0) {
            failureReason = "INVALID_BYTES";
        } else {
            try {
                long rows = Math.addExact(count.rows, 1);
                if (bytes == null || count.bytes == null) {
                    count.bytes = null;
                } else {
                    try {
                        count.bytes = Math.addExact(count.bytes, bytes);
                        count.byteMeter.markEvent(bytes);
                    } catch (ArithmeticException byteOverflow) {
                        count.bytes = null;
                    }
                }
                count.rows = rows;
                count.rowMeter.markEvent();
            } catch (ArithmeticException overflow) {
                failureReason = "COUNTER_OVERFLOW";
            }
        }
    }

    /** Uses SeaTunnel's own estimate, on a copy so a cached size cannot outlive row mutation. */
    public static Long payloadBytes(SeaTunnelRow row) {
        try {
            int size = row.copy().getBytesSizeChecked();
            return size < 0 ? null : (long) size;
        } catch (RuntimeException invalidRow) {
            return null;
        }
    }

    public synchronized long[] processingCount(String table) {
        if (table == null) return null;
        Count count = counts.get(table);
        return failureReason != null || count == null
                ? null
                : new long[] {
                    count.rows, count.bytes == null ? 0 : count.bytes, count.bytes == null ? 1 : 0
                };
    }

    public synchronized Set<String> tables() {
        return failureReason == null
                ? Collections.unmodifiableSet(new TreeSet<>(counts.keySet()))
                : Collections.emptySet();
    }

    public synchronized void enableCommitMetrics(String table) {
        if ("sink".equals(direction) && table != null && counts.containsKey(table)) {
            commits.computeIfAbsent(table, CommitCount::new);
        }
    }

    public synchronized void confirmCommit(String table, long rows, Long bytes, long observedAt) {
        if (table == null) return;
        CommitCount commit = commits.get(table);
        Count count = counts.get(table);
        if (commit == null || count == null) return;
        boolean invalid =
                rows < commit.rows
                        || rows > count.rows
                        || bytes != null
                                && (bytes < 0
                                        || count.bytes != null && bytes > count.bytes
                                        || commit.bytes != null && bytes < commit.bytes)
                        || observedAt <= 0;
        if (invalid) {
            commit.failed = true;
            return;
        }
        long rowDelta = rows - commit.rows;
        if (rowDelta > 0) commit.rowMeter.markEvent(rowDelta);
        if (bytes == null || commit.bytes == null || count.bytes == null) {
            commit.bytes = null;
        } else {
            long byteDelta = bytes - commit.bytes;
            if (byteDelta > 0) commit.byteMeter.markEvent(byteDelta);
            commit.bytes = bytes;
        }
        commit.rows = rows;
        commit.observedAt = observedAt;
        commit.failed = false;
    }

    public synchronized void commitUnavailable(String table) {
        if (table == null) return;
        CommitCount commit = commits.get(table);
        if (commit != null) commit.failed = true;
    }

    private static final class Count {
        private long rows;
        private Long bytes = 0L;
        private final ThreadSafeQPSMeter rowMeter;
        private final ThreadSafeQPSMeter byteMeter;

        private Count(String table) {
            rowMeter = new ThreadSafeQPSMeter(table + ".rows");
            byteMeter = new ThreadSafeQPSMeter(table + ".bytes");
        }
    }

    private static final class CommitCount {
        private long rows;
        private Long bytes = 0L;
        private long observedAt;
        private boolean failed;
        private final ThreadSafeQPSMeter rowMeter;
        private final ThreadSafeQPSMeter byteMeter;

        private CommitCount(String table) {
            rowMeter = new ThreadSafeQPSMeter(table + ".committedRows");
            byteMeter = new ThreadSafeQPSMeter(table + ".committedBytes");
        }
    }

    public String toJson() {
        return toJson(Collections.singletonList(this));
    }

    public synchronized TableSnapshot snapshot(String table) {
        if (failureReason != null || table == null || !counts.containsKey(table)) return null;
        return singleSnapshot(table, System.currentTimeMillis());
    }

    /** A single-table aggregation for native gauges; work is proportional to replica count. */
    public static TableSnapshot snapshot(
            List<TableMetrics> metrics, String direction, String table) {
        if (metrics == null || metrics.isEmpty() || direction == null || table == null) return null;
        MutableSnapshot aggregate = null;
        long now = System.currentTimeMillis();
        for (TableMetrics metric : metrics) {
            if (metric == null) return null;
            synchronized (metric) {
                if (metric.failureReason != null) return null;
                if (!direction.equals(metric.direction)) continue;
                if (!metric.counts.containsKey(table)) continue;
                if (aggregate == null) aggregate = new MutableSnapshot(table, direction);
                if (!aggregate.add(metric.singleSnapshot(table, now))) return null;
            }
        }
        return aggregate == null ? null : aggregate.freeze();
    }

    public static Map<String, TableSnapshot> snapshot(List<TableMetrics> metrics) {
        return aggregate(metrics, null).tables;
    }

    /** Partitions the stable, sorted catalog using the largest possible table JSON values. */
    public static List<Map<String, Set<String>>> shardCatalog(Map<String, TableSnapshot> catalog) {
        List<Map<String, Set<String>>> shards = new ArrayList<>();
        Map<String, Set<String>> shard = new LinkedHashMap<>();
        int size = PAYLOAD_ENVELOPE_BYTES;
        for (TableSnapshot entry : catalog.values()) {
            int entrySize = maxTableJsonBytes(entry) + 1; // Table separator.
            if (size + entrySize > MAX_PAYLOAD) {
                shards.add(shard);
                shard = new LinkedHashMap<>();
                size = PAYLOAD_ENVELOPE_BYTES;
            }
            shard.computeIfAbsent(entry.direction, ignored -> new LinkedHashSet<>())
                    .add(entry.table);
            size += entrySize;
        }
        if (!shard.isEmpty()) {
            shards.add(shard);
        }
        return shards;
    }

    private static int maxTableJsonBytes(TableSnapshot entry) {
        TableSnapshot minimumNumbers =
                new TableSnapshot(
                        entry.table,
                        entry.direction,
                        0L,
                        0L,
                        0.0,
                        0.0,
                        0L,
                        0L,
                        0.0,
                        0.0,
                        "UNAVAILABLE",
                        0L);
        try {
            return modifiedUtfBytes(JSON.writeValueAsString(minimumNumbers.asMap()))
                    + TABLE_NUMERIC_GROWTH_BYTES;
        } catch (Exception invalid) {
            throw new IllegalStateException("Cannot size table metrics JSON", invalid);
        }
    }

    public static String toJson(List<TableMetrics> metrics) {
        return toJson(metrics, null);
    }

    public static String toJson(List<TableMetrics> metrics, Map<String, Set<String>> shard) {
        SnapshotResult result = aggregate(metrics, shard);
        String value = result.failure == null ? boundedJson(result) : null;
        if (value != null) return value;
        return failureJson(result.failure == null ? "TABLE_LIMIT_EXCEEDED" : result.failure);
    }

    private TableSnapshot singleSnapshot(String table, long now) {
        Count count = counts.get(table);
        CommitCount commit = commits.get(table);
        boolean available =
                "sink".equals(direction)
                        && commit != null
                        && !commit.failed
                        && (count.rows == 0
                                || commit.observedAt > 0
                                        && now >= commit.observedAt
                                        && now - commit.observedAt <= COMMIT_MAX_AGE_MILLIS);
        return new TableSnapshot(
                table,
                direction,
                count.rows,
                count.bytes,
                finiteRate(count.rowMeter),
                count.bytes == null ? null : finiteRate(count.byteMeter),
                available ? commit.rows : null,
                available && count.bytes != null ? commit.bytes : null,
                available ? finiteRate(commit.rowMeter) : null,
                available && count.bytes != null && commit.bytes != null
                        ? finiteRate(commit.byteMeter)
                        : null,
                available ? "AVAILABLE" : "UNAVAILABLE",
                available ? count.rows == 0 ? now : commit.observedAt : null);
    }

    private static double finiteRate(ThreadSafeQPSMeter meter) {
        double rate = meter.getRate();
        return Double.isFinite(rate) && rate >= 0 ? rate : 0.0;
    }

    private static SnapshotResult aggregate(
            List<TableMetrics> metrics, Map<String, Set<String>> shard) {
        if (metrics == null || metrics.isEmpty())
            return new SnapshotResult(Collections.emptyMap(), "TABLE_CATALOG_UNAVAILABLE");
        Map<String, MutableSnapshot> aggregate = new TreeMap<>();
        String failure = null;
        long now = System.currentTimeMillis();
        for (TableMetrics metric : metrics) {
            if (metric == null) {
                failure = "TABLE_CATALOG_UNAVAILABLE";
                break;
            }
            synchronized (metric) {
                if (metric.failureReason != null) {
                    failure = metric.failureReason;
                    break;
                }
                Set<String> tables = metric.counts.keySet();
                Set<String> selected =
                        shard == null
                                ? tables
                                : shard.getOrDefault(metric.direction, Collections.emptySet());
                Set<String> smaller = tables.size() < selected.size() ? tables : selected;
                Set<String> larger = smaller == tables ? selected : tables;
                for (String table : smaller) {
                    if (smaller != larger && !larger.contains(table)) continue;
                    String key = metric.direction + "\u0000" + table;
                    MutableSnapshot target = aggregate.get(key);
                    if (target == null) {
                        target = new MutableSnapshot(table, metric.direction);
                        aggregate.put(key, target);
                    }
                    if (!target.add(metric.singleSnapshot(table, now))) {
                        failure = "COUNTER_OVERFLOW";
                        break;
                    }
                }
            }
            if (failure != null) break;
        }
        if (failure != null) return new SnapshotResult(Collections.emptyMap(), failure);
        Map<String, TableSnapshot> tables = new TreeMap<>();
        aggregate.forEach((key, value) -> tables.put(key, value.freeze()));
        return new SnapshotResult(Collections.unmodifiableMap(tables), null);
    }

    private static String boundedJson(SnapshotResult result) {
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("version", 2);
            payload.put("complete", true);
            payload.put("truncated", false);
            List<Map<String, Object>> tables = new ArrayList<>();
            for (TableSnapshot snapshot : result.tables.values()) tables.add(snapshot.asMap());
            payload.put("tables", tables);
            String value = JSON.writeValueAsString(payload);
            return fitsMetricDump(value) ? value : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    /** Flink metric dumps use DataOutput.writeUTF's modified UTF-8 encoding. */
    public static boolean fitsMetricDump(String value) {
        return value != null && modifiedUtfBytes(value) <= MAX_PAYLOAD;
    }

    private static int modifiedUtfBytes(String value) {
        int encodedSize = 0;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            encodedSize += c >= 1 && c <= 127 ? 1 : c <= 2047 ? 2 : 3;
            if (encodedSize > MAX_PAYLOAD) break;
        }
        return encodedSize;
    }

    private static String failureJson(String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("version", 2);
        payload.put("complete", false);
        payload.put("truncated", "TABLE_LIMIT_EXCEEDED".equals(reason));
        payload.put("failureReason", reason);
        payload.put("tables", Collections.emptyList());
        try {
            return JSON.writeValueAsString(payload);
        } catch (Exception ignored) {
            return "{\"version\":2,\"complete\":false,\"truncated\":false,\"failureReason\":\"SERIALIZATION_FAILED\",\"tables\":[]}";
        }
    }

    private static final class SnapshotResult {
        private final Map<String, TableSnapshot> tables;
        private final String failure;

        private SnapshotResult(Map<String, TableSnapshot> tables, String failure) {
            this.tables = tables;
            this.failure = failure;
        }
    }

    private static final class MutableSnapshot {
        private final String table;
        private final String direction;
        private long rows;
        private Long bytes = 0L;
        private double qps;
        private Double bytesPerSecond = 0.0;
        private Long committedRows = 0L;
        private Long committedBytes = 0L;
        private Double committedQps = 0.0;
        private Double committedBytesPerSecond = 0.0;
        private String commitStatus = "AVAILABLE";
        private Long commitObservedAt = Long.MAX_VALUE;

        private MutableSnapshot(String table, String direction) {
            this.table = table;
            this.direction = direction;
        }

        private boolean add(TableSnapshot value) {
            try {
                rows = Math.addExact(rows, value.rows);
            } catch (ArithmeticException overflow) {
                return false;
            }
            bytes = addNullable(bytes, value.bytes);
            qps += value.qps;
            bytesPerSecond = sumRate(bytesPerSecond, value.bytesPerSecond);
            if (bytes == null) bytesPerSecond = null;
            if (!"AVAILABLE".equals(value.commitStatus) || !"AVAILABLE".equals(commitStatus)) {
                commitStatus = "UNAVAILABLE";
                committedRows = null;
                committedBytes = null;
                committedQps = null;
                committedBytesPerSecond = null;
                commitObservedAt = null;
            } else {
                committedRows = addNullable(committedRows, value.committedRows);
                if (committedRows == null) {
                    commitStatus = "UNAVAILABLE";
                    committedBytes = null;
                    committedQps = null;
                    committedBytesPerSecond = null;
                    commitObservedAt = null;
                } else {
                    committedBytes = addNullable(committedBytes, value.committedBytes);
                    if (bytes == null) committedBytes = null;
                    committedQps = sumRate(committedQps, value.committedQps);
                    committedBytesPerSecond =
                            sumRate(committedBytesPerSecond, value.committedBytesPerSecond);
                    if (committedBytes == null) committedBytesPerSecond = null;
                    commitObservedAt = Math.min(commitObservedAt, value.commitObservedAt);
                }
            }
            return true;
        }

        private TableSnapshot freeze() {
            return new TableSnapshot(
                    table,
                    direction,
                    rows,
                    bytes,
                    qps,
                    bytesPerSecond,
                    committedRows,
                    committedBytes,
                    committedQps,
                    committedBytesPerSecond,
                    commitStatus,
                    commitObservedAt);
        }
    }

    private static Long addNullable(Long left, Long right) {
        if (left == null || right == null) return null;
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException overflow) {
            return null;
        }
    }

    private static Double sumRate(Double left, Double right) {
        if (left == null || right == null) return null;
        double sum = left + right;
        return Double.isFinite(sum) ? sum : null;
    }

    public static final class TableSnapshot {
        private final String table;
        private final String direction;
        private final Long rows;
        private final Long bytes;
        private final Double qps;
        private final Double bytesPerSecond;
        private final Long committedRows;
        private final Long committedBytes;
        private final Double committedQps;
        private final Double committedBytesPerSecond;
        private final String commitStatus;
        private final Long commitObservedAt;

        private TableSnapshot(
                String table,
                String direction,
                Long rows,
                Long bytes,
                Double qps,
                Double bytesPerSecond,
                Long committedRows,
                Long committedBytes,
                Double committedQps,
                Double committedBytesPerSecond,
                String commitStatus,
                Long commitObservedAt) {
            this.table = table;
            this.direction = direction;
            this.rows = rows;
            this.bytes = bytes;
            this.qps = qps;
            this.bytesPerSecond = bytesPerSecond;
            this.committedRows = committedRows;
            this.committedBytes = committedBytes;
            this.committedQps = committedQps;
            this.committedBytesPerSecond = committedBytesPerSecond;
            this.commitStatus = commitStatus;
            this.commitObservedAt = commitObservedAt;
        }

        public String getTable() {
            return table;
        }

        public String getDirection() {
            return direction;
        }

        public Long getRows() {
            return rows;
        }

        public Long getBytes() {
            return bytes;
        }

        public Double getQps() {
            return qps;
        }

        public Double getBytesPerSecond() {
            return bytesPerSecond;
        }

        public Long getCommittedRows() {
            return committedRows;
        }

        public Long getCommittedBytes() {
            return committedBytes;
        }

        public Double getCommittedQps() {
            return committedQps;
        }

        public Double getCommittedBytesPerSecond() {
            return committedBytesPerSecond;
        }

        public String getCommitStatus() {
            return commitStatus;
        }

        public Long getCommitObservedAt() {
            return commitObservedAt;
        }

        private Map<String, Object> asMap() {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("table", table);
            result.put("direction", direction);
            result.put("rows", rows);
            result.put("bytes", bytes);
            result.put("byteSemantics", BYTE_SEMANTICS);
            result.put("qps", qps);
            result.put("bytesPerSecond", bytesPerSecond);
            result.put("committedRows", committedRows);
            result.put("committedBytes", committedBytes);
            result.put("committedQps", committedQps);
            result.put("committedBytesPerSecond", committedBytesPerSecond);
            result.put("commitStatus", commitStatus);
            result.put("commitObservedAt", commitObservedAt);
            return result;
        }
    }
}
