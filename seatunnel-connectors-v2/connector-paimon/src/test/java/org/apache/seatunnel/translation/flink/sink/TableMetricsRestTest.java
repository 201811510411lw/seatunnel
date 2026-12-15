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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.core.starter.flink.execution.SinkWriteRoutingPartitioner;
import org.apache.seatunnel.translation.flink.metric.FlinkMetricContext;
import org.apache.seatunnel.translation.flink.source.FlinkRowCollector;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.URL;
import java.net.URLEncoder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableMetricsRestTest {
    @TempDir Path warehouse;

    @Test
    @Timeout(90)
    void actualFlinkMetricGroupExposesPerSubtaskCatalogAndRowsViaRest() throws Exception {
        try (PaimonCatalog catalog =
                new PaimonCatalog("paimon", sinkConfig(warehouse.toString()))) {
            catalog.open();
            TablePath target = TablePath.of("target", "merged");
            catalog.createDatabase(target, false);
            catalog.createTable(
                    target,
                    CatalogTable.of(
                            TableIdentifier.of("paimon", "target", "merged"),
                            TableSchema.builder()
                                    .column(
                                            PhysicalColumn.of(
                                                    "id",
                                                    BasicType.INT_TYPE,
                                                    (Long) null,
                                                    false,
                                                    null,
                                                    null))
                                    .primaryKey(
                                            PrimaryKey.of("pk", Collections.singletonList("id")))
                                    .build(),
                            new HashMap<>(),
                            Collections.emptyList(),
                            "metrics-rest"),
                    false);
        }
        Configuration config = new Configuration();
        config.setInteger(RestOptions.PORT, 0);
        config.setLong("metrics.fetcher.update-interval", 50L);
        MiniCluster cluster =
                new MiniCluster(
                        new MiniClusterConfiguration.Builder()
                                .setConfiguration(config)
                                .setNumTaskManagers(1)
                                .setNumSlotsPerTaskManager(2)
                                .build());
        try {
            cluster.start();
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(2);
            env.enableCheckpointing(500);
            CatalogTable targetTable;
            try (PaimonCatalog catalog =
                    new PaimonCatalog("paimon", sinkConfig(warehouse.toString()))) {
                catalog.open();
                targetTable = catalog.getTable(TablePath.of("target", "merged"));
            }
            PaimonSink sink = new PaimonSink(sinkConfig(warehouse.toString()), targetTable);
            JobContext job = new JobContext(113L);
            job.setJobMode(JobMode.STREAMING);
            job.setEnableCheckpoint(true);
            sink.setJobContext(job);
            org.apache.seatunnel.api.sink.SinkWriteRouting routing =
                    sink.getWriteRouting().orElseThrow(IllegalStateException::new);
            env.addSource(new MetricsSource())
                    .returns(TypeInformation.of(SeaTunnelRow.class))
                    .name("TableMetricsSource")
                    .disableChaining()
                    .map(
                            (MapFunction<SeaTunnelRow, SeaTunnelRow>)
                                    row -> {
                                        row.setTableId("target.merged");
                                        return row;
                                    })
                    .partitionCustom(
                            new SinkWriteRoutingPartitioner(),
                            new SinkWriteRoutingPartitioner.RoutingKeySelector(routing, 2))
                    .sinkTo(
                            new FlinkRecoverySink<>(
                                    new FlinkSink<>(
                                            sink, Collections.singletonList(targetTable), 2),
                                    2))
                    .name("TableMetricsSink")
                    .disableChaining();
            JobGraph graph = env.getStreamGraph().getJobGraph();
            cluster.submitJob(graph).get(20, TimeUnit.SECONDS);
            String base = cluster.getRestAddress().get().toString() + "/jobs/" + graph.getJobID();
            Map<String, Long> totals = new HashMap<>();
            Map<String, Long> nativeTotals = new HashMap<>();
            Map<String, Long> committedTotals = new HashMap<>();
            Set<String> discoveredIds = new TreeSet<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
            boolean complete = false;
            while (System.nanoTime() < deadline && !complete) {
                totals.clear();
                nativeTotals.clear();
                committedTotals.clear();
                discoveredIds.clear();
                JsonNode details = get(base);
                int observed = 0;
                int committedProofs = 0;
                for (JsonNode node : details.path("vertices")) {
                    String vertex = node.path("id").asText();
                    for (int subtask = 0; subtask < node.path("parallelism").asInt(); subtask++) {
                        String endpoint =
                                base + "/vertices/" + vertex + "/subtasks/" + subtask + "/metrics";
                        List<String> ids = new ArrayList<>();
                        for (JsonNode metric : get(endpoint)) {
                            String id = metric.path("id").asText();
                            discoveredIds.add(id);
                            if (isTableGauge(id)
                                    || id.contains("SourceReceived")
                                            && (id.endsWith("#source%2Ea")
                                                    || id.endsWith("#source%2Eb")
                                                    || id.endsWith("#source%2Eidle"))
                                    || id.contains("SinkWrite") && id.contains("#")
                                    || id.contains("SinkCommitted") && id.contains("#")) {
                                ids.add(id);
                            }
                        }
                        if (ids.isEmpty()) {
                            continue;
                        }
                        JsonNode values =
                                get(
                                        endpoint
                                                + "?get="
                                                + URLEncoder.encode(
                                                        String.join(",", ids), "UTF-8"));
                        Set<String> subtaskTables = new TreeSet<>();
                        for (JsonNode value : values) {
                            String id = value.get("id").asText();
                            if (!isTableGauge(id)) {
                                if (!value.hasNonNull("value")
                                        || "null".equals(value.get("value").asText())) {
                                    continue;
                                }
                                if (id.contains("SinkCommitted")
                                        && id.endsWith("#target%2Emerged")) {
                                    if (id.endsWith("SinkCommittedCount#target%2Emerged")) {
                                        committedTotals.merge(
                                                "rows",
                                                Long.parseLong(value.get("value").asText()),
                                                Long::sum);
                                    } else if (id.endsWith("SinkCommittedBytes#target%2Emerged")) {
                                        committedTotals.merge(
                                                "bytes",
                                                Long.parseLong(value.get("value").asText()),
                                                Long::sum);
                                    } else if (id.endsWith("SinkCommittedQPS#target%2Emerged")
                                            || id.endsWith(
                                                    "SinkCommittedBytesPerSeconds#target%2Emerged")) {
                                        double rate =
                                                Double.parseDouble(value.get("value").asText());
                                        assertTrue(Double.isFinite(rate) && rate >= 0);
                                        committedTotals.merge("rates", 1L, Long::sum);
                                    }
                                    continue;
                                }
                                for (String table :
                                        Arrays.asList(
                                                "source.a",
                                                "source.b",
                                                "source.idle",
                                                "target.merged")) {
                                    String prefix =
                                            table.startsWith("source.")
                                                    ? "SourceReceived"
                                                    : "SinkWrite";
                                    String suffix = "#" + table.replace(".", "%2E");
                                    if (id.endsWith(prefix + "Count" + suffix)) {
                                        nativeTotals.merge(
                                                table + ":rows",
                                                Long.parseLong(value.get("value").asText()),
                                                Long::sum);
                                    } else if (id.endsWith(prefix + "Bytes" + suffix)) {
                                        nativeTotals.merge(
                                                table + ":bytes",
                                                Long.parseLong(value.get("value").asText()),
                                                Long::sum);
                                    } else if (id.endsWith(prefix + "QPS" + suffix)
                                            || id.endsWith(prefix + "BytesPerSeconds" + suffix)) {
                                        double rate =
                                                Double.parseDouble(value.get("value").asText());
                                        assertTrue(Double.isFinite(rate) && rate >= 0);
                                        if (table.equals("source.idle")) {
                                            assertEquals(0, rate);
                                        }
                                        nativeTotals.merge(table + ":rates", 1L, Long::sum);
                                    }
                                }
                                continue;
                            }
                            JsonNode payload =
                                    new ObjectMapper().readTree(value.get("value").asText());
                            assertTrue(payload.get("complete").asBoolean());
                            assertEquals(
                                    graph.getJobID().toHexString(), payload.get("jobId").asText());
                            assertEquals(subtask, payload.get("subtaskIndex").asInt());
                            assertEquals(0, payload.get("attemptNumber").asInt());
                            long sampledAt = payload.get("sampledAt").asLong();
                            assertTrue(sampledAt > 0 && sampledAt <= System.currentTimeMillis());
                            assertTrue(System.currentTimeMillis() - sampledAt < 30000);
                            for (JsonNode table : payload.get("tables")) {
                                assertTrue(subtaskTables.add(table.get("table").asText()));
                                assertEquals(
                                        TableMetrics.BYTE_SEMANTICS,
                                        table.get("byteSemantics").asText());
                                totals.merge(
                                        table.get("table").asText(),
                                        table.get("rows").asLong(),
                                        Long::sum);
                                if (table.get("rows").asLong() > 0) {
                                    assertTrue(table.get("bytes").asLong() > 0);
                                }
                                if ("sink".equals(table.get("direction").asText())
                                        && "target.merged".equals(table.get("table").asText())
                                        && "AVAILABLE".equals(table.get("commitStatus").asText())
                                        && table.hasNonNull("committedRows")
                                        && table.hasNonNull("committedBytes")
                                        && table.hasNonNull("commitObservedAt")) {
                                    committedTotals.merge(
                                            "jsonRows",
                                            table.get("committedRows").asLong(),
                                            Long::sum);
                                    committedTotals.merge(
                                            "jsonBytes",
                                            table.get("committedBytes").asLong(),
                                            Long::sum);
                                    committedProofs++;
                                }
                            }
                            observed++;
                        }
                    }
                }
                complete =
                        observed == 6
                                && totals.size() == 155
                                && Long.valueOf(1).equals(totals.get("source.a"))
                                && Long.valueOf(1).equals(totals.get("source.b"))
                                && Long.valueOf(2).equals(totals.get("target.merged"))
                                && Long.valueOf(1).equals(nativeTotals.get("source.a:rows"))
                                && Long.valueOf(1).equals(nativeTotals.get("source.b:rows"))
                                && Long.valueOf(0).equals(nativeTotals.get("source.idle:rows"))
                                && Long.valueOf(2).equals(nativeTotals.get("target.merged:rows"))
                                && Long.valueOf(4).equals(nativeTotals.get("source.a:bytes"))
                                && Long.valueOf(4).equals(nativeTotals.get("source.b:bytes"))
                                && Long.valueOf(0).equals(nativeTotals.get("source.idle:bytes"))
                                && Long.valueOf(8).equals(nativeTotals.get("target.merged:bytes"))
                                && committedProofs == 2
                                && Long.valueOf(2).equals(committedTotals.get("jsonRows"))
                                && Long.valueOf(8).equals(committedTotals.get("jsonBytes"))
                                && Long.valueOf(2).equals(committedTotals.get("rows"))
                                && Long.valueOf(8).equals(committedTotals.get("bytes"))
                                && Long.valueOf(4).equals(committedTotals.get("rates"))
                                && nativeTotals
                                        .keySet()
                                        .containsAll(
                                                Arrays.asList(
                                                        "source.a:rates",
                                                        "source.b:rates",
                                                        "source.idle:rates",
                                                        "target.merged:rates"));
                if (!complete) {
                    Thread.sleep(100);
                }
            }
            assertTrue(
                    complete,
                    "Source, writer, and committed gauges must be readable through Flink REST: "
                            + "json="
                            + totals
                            + ", native="
                            + nativeTotals
                            + ", committed="
                            + committedTotals
                            + ", ids="
                            + discoveredIds);
            assertEquals(4, nativeTotals.get("source.a:rates").longValue());
            assertEquals(4, nativeTotals.get("source.b:rates").longValue());
            assertEquals(4, nativeTotals.get("source.idle:rates").longValue());
            assertEquals(4, nativeTotals.get("target.merged:rates").longValue());
            assertEquals(4, committedTotals.get("rates").longValue());
            assertEquals(Long.valueOf(0), totals.get("source.idle"));
            cluster.cancelJob(graph.getJobID()).get(20, TimeUnit.SECONDS);
        } finally {
            cluster.closeAsync().get(20, TimeUnit.SECONDS);
        }
    }

    private JsonNode get(String address) throws Exception {
        java.net.URLConnection connection = new URL(address).openConnection();
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        try (java.io.InputStream input = connection.getInputStream()) {
            return new ObjectMapper().readTree(input);
        }
    }

    private static ReadonlyConfig sinkConfig(String warehouse) {
        Map<String, Object> config = new HashMap<>();
        config.put("warehouse", warehouse);
        config.put("plugin_name", "Paimon");
        config.put("database", "target");
        config.put("table", "merged");
        Map<String, String> tableOptions = new HashMap<>();
        tableOptions.put("bucket", "2");
        tableOptions.put("write-only", "true");
        config.put("paimon.table.write-props", tableOptions);
        return ReadonlyConfig.fromMap(config);
    }

    private static boolean isTableGauge(String id) {
        return id.endsWith(TableMetrics.GAUGE)
                || id.endsWith(TableMetrics.GAUGE + "__0_of_2")
                || id.endsWith(TableMetrics.GAUGE + "__1_of_2");
    }

    public static class MetricsSource extends RichParallelSourceFunction<SeaTunnelRow> {
        private volatile boolean running = true;

        @Override
        public void run(SourceContext<SeaTunnelRow> context) throws Exception {
            List<String> tables =
                    new ArrayList<>(Arrays.asList("source.a", "source.b", "source.idle"));
            for (int i = 0; i < 151; i++) {
                tables.add("source.member_record_" + i);
            }
            FlinkRowCollector collector =
                    new FlinkRowCollector(
                            ConfigFactory.empty(),
                            new FlinkMetricContext((StreamingRuntimeContext) getRuntimeContext()),
                            new TableMetrics("source", tables));
            collector.withReaderOutput(
                    new ReaderOutput<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow row) {
                            context.collect(row);
                        }

                        @Override
                        public void collect(SeaTunnelRow row, long timestamp) {
                            context.collectWithTimestamp(row, timestamp);
                        }

                        @Override
                        public void emitWatermark(Watermark watermark) {}

                        @Override
                        public void markIdle() {}

                        @Override
                        public void markActive() {}

                        @Override
                        public SourceOutput<SeaTunnelRow> createOutputForSplit(String split) {
                            return this;
                        }

                        @Override
                        public void releaseOutputForSplit(String split) {}
                    });
            SeaTunnelRow row =
                    new SeaTunnelRow(new Object[] {getRuntimeContext().getIndexOfThisSubtask()});
            row.setTableId(
                    getRuntimeContext().getIndexOfThisSubtask() == 0 ? "source.a" : "source.b");
            synchronized (context.getCheckpointLock()) {
                collector.collect(row);
            }
            while (running) {
                Thread.sleep(50);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }
}
