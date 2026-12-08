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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.sink.TableWrite;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonTableMetricsTest {
    @TempDir Path warehouse;

    @Test
    void actualWriterReportsTargetAndOnlySuccessfulWrites() throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("warehouse", warehouse.toString());
        options.put("plugin_name", "Paimon");
        options.put("database", "target");
        options.put("table", "merged");
        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        PaimonCatalog catalog = new PaimonCatalog("paimon", config);
        catalog.open();
        TablePath path = TablePath.of("target", "merged");
        catalog.createDatabase(path, false);
        CatalogTable table =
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
                                .build(),
                        new HashMap<>(),
                        Collections.emptyList(),
                        "test");
        catalog.createTable(path, table, false);
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        when(context.getNumberOfParallelSubtasks()).thenReturn(1);
        JobContext job = new JobContext();
        job.setJobMode(JobMode.STREAMING);
        PaimonSinkWriter writer =
                new PaimonSinkWriter(
                        context,
                        config,
                        CatalogTable.of(
                                TableIdentifier.of("paimon", "target", "source_schema", "merged"),
                                table),
                        catalog.getPaimonTable(path),
                        "test-metrics",
                        job,
                        new PaimonSinkConfig(config),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
        try {
            assertEquals(0, payload(writer).get("tables").get(0).get("rows").asLong());
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {7});
            row.setTableId("source.original");
            writer.write(row);
            assertEquals(
                    "target.merged", payload(writer).get("tables").get(0).get("table").asText());
            assertEquals(1, payload(writer).get("tables").get(0).get("rows").asLong());
            SeaTunnelRow control = new SeaTunnelRow(0);
            control.setOptions(Collections.singletonMap("schema_change_event", "control"));
            writer.write(control);
            Field field = PaimonSinkWriter.class.getDeclaredField("tableWrite");
            field.setAccessible(true);
            TableWrite original = (TableWrite) field.get(writer);
            TableWrite failure = mock(TableWrite.class);
            doThrow(new java.io.IOException("rejected"))
                    .when(failure)
                    .write(any(InternalRow.class));
            field.set(writer, failure);
            try {
                assertThrows(RuntimeException.class, () -> writer.write(row));
                assertEquals(1, payload(writer).get("tables").get(0).get("rows").asLong());
            } finally {
                field.set(writer, original);
            }
        } finally {
            writer.close();
            catalog.close();
        }
    }

    private JsonNode payload(PaimonSinkWriter writer) throws Exception {
        return new ObjectMapper().readTree(TableMetrics.toJson(writer.tableMetrics()));
    }
}
