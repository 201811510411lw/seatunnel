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
package org.apache.seatunnel.connectors.seatunnel.paimon.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableWrite;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonCommitMetricsIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void backgroundProofConfirmsRealCommitWithoutAnotherPrepare() throws Exception {
        try (Fixture fixture = new Fixture("background")) {
            PaimonSinkWriter writer = fixture.writer(0, 1, null);
            try (AutoCloseable closeWriter = writer::close) {
                writer.write(row(1));
                PaimonCommitInfo pending = writer.prepareCommit(1).get();
                // Do not invoke the observation test seam: production refresh must notice this.
                fixture.commit(pending);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (System.nanoTime() < deadline
                        && table(writer).get("committedRows").isNull()) {
                    Thread.sleep(20);
                }
                assertEquals("AVAILABLE", table(writer).get("commitStatus").asText());
                assertEquals(1, table(writer).get("committedRows").asLong());
                assertEquals(4, table(writer).get("committedBytes").asLong());
            }
        }
    }

    @Test
    void realGlobalCommitConfirmsTwoWritersOnceAndKeepsOtherTableIsolated() throws Exception {
        try (Fixture a = new Fixture("a");
                Fixture b = new Fixture("b")) {
            PaimonSinkWriter a0 = a.writer(0, 2, null);
            PaimonSinkWriter a1 = a.writer(1, 2, null);
            PaimonSinkWriter b0 = b.writer(0, 1, null);
            try (AutoCloseable closeA0 = a0::close;
                    AutoCloseable closeA1 = a1::close;
                    AutoCloseable closeB0 = b0::close) {
                a0.write(row(1));
                a1.write(row(2));
                b0.write(row(3));
                PaimonCommitInfo c0 = a0.prepareCommit(1).get();
                PaimonCommitInfo c1 = a1.prepareCommit(1).get();
                b0.prepareCommit(1);
                observe(a0);
                observe(a1);
                observe(b0);
                assertTrue(table(a0).get("committedRows").isNull());
                a.commit(c0, c1);
                observe(a0);
                observe(a1);
                observe(b0);
                assertEquals(
                        2,
                        a.table
                                .snapshotManager()
                                .latestSnapshotOfUser("metric-user")
                                .get()
                                .totalRecordCount());
                assertEquals(1, table(a0).get("committedRows").asLong());
                assertEquals(4, table(a0).get("committedBytes").asLong());
                assertEquals(1, table(a1).get("committedRows").asLong());
                assertTrue(table(b0).get("committedRows").isNull());
                a.commit(c0, c1); // actual Paimon filterAndCommit retry
                observe(a0);
                observe(a1);
                assertEquals(1, table(a0).get("committedRows").asLong());
                assertEquals(1, table(a1).get("committedRows").asLong());
                a0.prepareCommit(2);
                a1.prepareCommit(2); // empty prepares cannot increment counts
                observe(a0);
                observe(a1);
                assertEquals(1, table(a0).get("committedRows").asLong());
            }
        }
    }

    @Test
    void realRestoreOfPendingFilesDoesNotCountOldAttemptAndFailedPrepareIsNotEvidence()
            throws Exception {
        try (Fixture fixture = new Fixture("restore")) {
            List<PaimonSinkState> state;
            PaimonSinkWriter old = fixture.writer(0, 1, null);
            try (AutoCloseable closeOld = old::close) {
                old.write(row(1));
                old.prepareCommit(40);
                state = old.snapshotState(40);
            }
            PaimonSinkWriter restored = fixture.writer(0, 1, state);
            try (AutoCloseable closeRestored = restored::close) {
                observe(restored);
                assertEquals(0, table(restored).get("rows").asLong());
                assertEquals(0, table(restored).get("committedRows").asLong());
                assertEquals(
                        1,
                        fixture.table
                                .snapshotManager()
                                .latestSnapshotOfUser("metric-user")
                                .get()
                                .totalRecordCount());
                restored.write(row(2));
                Field field = PaimonSinkWriter.class.getDeclaredField("tableWrite");
                field.setAccessible(true);
                TableWrite original = (TableWrite) field.get(restored);
                StreamTableWrite broken = mock(StreamTableWrite.class);
                when(broken.prepareCommit(anyBoolean(), anyLong()))
                        .thenThrow(new IOException("prepare failed"));
                field.set(restored, broken);
                try {
                    assertThrows(RuntimeException.class, () -> restored.prepareCommit(41));
                } finally {
                    field.set(restored, original);
                }
                observe(restored);
                assertTrue(table(restored).get("committedRows").isNull());
                PaimonCommitInfo next = restored.prepareCommit(42).get();
                fixture.commit(next);
                observe(restored);
                assertEquals(1, table(restored).get("committedRows").asLong());
                assertEquals(4, table(restored).get("committedBytes").asLong());
                assertEquals(
                        2,
                        fixture.table
                                .snapshotManager()
                                .latestSnapshotOfUser("metric-user")
                                .get()
                                .totalRecordCount());
            }
        }
    }

    @Test
    void laterCompletedCheckpointIncludesEarlierPendingBatchWithoutDoubleCounting()
            throws Exception {
        try (Fixture fixture = new Fixture("pending")) {
            PaimonSinkWriter writer = fixture.writer(0, 1, null);
            try (AutoCloseable closeWriter = writer::close) {
                writer.write(row(7));
                PaimonCommitInfo earlier = writer.prepareCommit(7).get();
                // A later checkpoint completion can make the older pending batch eligible too.
                // Neither prepare nor the later identifier alone is proof of a target commit.
                writer.write(row(8));
                PaimonCommitInfo later = writer.prepareCommit(8).get();
                observe(writer);
                assertTrue(table(writer).get("committedRows").isNull());
                fixture.commit(earlier);
                observe(writer);
                assertEquals(1, table(writer).get("committedRows").asLong());
                assertEquals(4, table(writer).get("committedBytes").asLong());
                fixture.commit(later);
                observe(writer);
                assertEquals(2, table(writer).get("committedRows").asLong());
                assertEquals(8, table(writer).get("committedBytes").asLong());
                fixture.commit(earlier, later);
                observe(writer);
                assertEquals(2, table(writer).get("committedRows").asLong());
                assertEquals(8, table(writer).get("committedBytes").asLong());
                assertEquals(
                        2,
                        fixture.table
                                .snapshotManager()
                                .latestSnapshotOfUser("metric-user")
                                .get()
                                .totalRecordCount());
            }
        }
    }

    private static SeaTunnelRow row(int value) {
        return new SeaTunnelRow(new Object[] {value});
    }

    private static void observe(PaimonSinkWriter writer) throws Exception {
        Field field = PaimonSinkWriter.class.getDeclaredField("commitMetrics");
        field.setAccessible(true);
        ((PaimonCommitMetrics) field.get(writer)).observe(System.nanoTime());
    }

    private static JsonNode table(PaimonSinkWriter writer) throws Exception {
        return new ObjectMapper()
                .readTree(TableMetrics.toJson(writer.tableMetrics()))
                .get("tables")
                .get(0);
    }

    private final class Fixture implements AutoCloseable {
        private final ReadonlyConfig config;
        private final PaimonCatalog catalog;
        private final CatalogTable schema;
        private final FileStoreTable table;

        private Fixture(String name) {
            Map<String, Object> options = new HashMap<>();
            options.put("warehouse", warehouse.toString());
            options.put("plugin_name", "Paimon");
            options.put("database", "target");
            options.put("table", name);
            config = ReadonlyConfig.fromMap(options);
            catalog = new PaimonCatalog("paimon", config);
            catalog.open();
            TablePath path = TablePath.of("target", name);
            catalog.createDatabase(path, true);
            schema =
                    CatalogTable.of(
                            TableIdentifier.of("paimon", "target", name),
                            TableSchema.builder()
                                    .column(
                                            PhysicalColumn.of(
                                                    "id",
                                                    BasicType.INT_TYPE,
                                                    (Long) null,
                                                    false,
                                                    null,
                                                    null))
                                    .build(),
                            new HashMap<>(),
                            Collections.emptyList(),
                            "test");
            catalog.createTable(path, schema, false);
            table = (FileStoreTable) catalog.getPaimonTable(path);
        }

        private PaimonSinkWriter writer(int index, int parallelism, List<PaimonSinkState> states) {
            SinkWriter.Context context = mock(SinkWriter.Context.class);
            when(context.getNumberOfParallelSubtasks()).thenReturn(parallelism);
            when(context.getIndexOfSubtask()).thenReturn(index);
            JobContext job = new JobContext();
            job.setJobMode(JobMode.STREAMING);
            if (states != null)
                return new PaimonSinkWriter(
                        context,
                        config,
                        schema,
                        table,
                        "metric-user",
                        states,
                        job,
                        new PaimonSinkConfig(config),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
            return new PaimonSinkWriter(
                    context,
                    config,
                    schema,
                    table,
                    "metric-user",
                    job,
                    new PaimonSinkConfig(config),
                    new PaimonHadoopConfiguration(),
                    new PaimonBucketAssignerFactory());
        }

        private void commit(PaimonCommitInfo... commits) throws Exception {
            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(table, new PaimonHadoopConfiguration());
            try (AutoCloseable closeCommitter = committer::close) {
                committer.commit(
                        Collections.singletonList(committer.combine(Arrays.asList(commits))));
            }
        }

        @Override
        public void close() {
            catalog.close();
        }
    }
}
