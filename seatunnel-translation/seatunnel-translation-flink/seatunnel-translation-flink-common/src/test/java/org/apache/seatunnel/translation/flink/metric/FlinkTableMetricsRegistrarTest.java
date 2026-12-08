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

package org.apache.seatunnel.translation.flink.metric;

import org.apache.seatunnel.api.common.metrics.Gauge;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

class FlinkTableMetricsRegistrarTest {
    @Test
    void registersRealTableGaugesAndAggregatesMultipleWriters() {
        Map<String, Gauge<?>> gauges = new HashMap<>();
        MetricsContext context = recordingContext(gauges);
        TableMetrics first = new TableMetrics("sink", Collections.singletonList("db.orders"));
        TableMetrics second = new TableMetrics("sink", Collections.singletonList("db.orders"));
        AtomicReference<List<TableMetrics>> current =
                new AtomicReference<>(Arrays.asList(first, second));

        FlinkTableMetricsRegistrar.register(context, current::get);
        first.record("db.orders", 4);
        second.record("db.orders", 6);

        assertEquals(2L, gauges.get(MetricNames.SINK_WRITE_COUNT + "#db%2Eorders").getValue());
        assertEquals(10L, gauges.get(MetricNames.SINK_WRITE_BYTES + "#db%2Eorders").getValue());
        assertTrue(gauges.containsKey(MetricNames.SINK_WRITE_QPS + "#db%2Eorders"));
        assertTrue(gauges.containsKey(MetricNames.SINK_WRITE_BYTES_PER_SECONDS + "#db%2Eorders"));
        assertNull(gauges.get(MetricNames.SINK_COMMITTED_COUNT + "#db%2Eorders").getValue());
        assertTrue(gauges.containsKey(TableMetrics.GAUGE));

        current.set(Collections.singletonList(first));
        assertNull(gauges.get(MetricNames.SINK_WRITE_COUNT + "#db%2Eorders").getValue());
        assertTrue(
                gauges.get(TableMetrics.GAUGE).getValue().toString().contains("CATALOG_CHANGED"));
        current.set(Arrays.asList(first, second));
        second.record("unknown", 1);
        assertNull(gauges.get(MetricNames.SINK_WRITE_COUNT + "#db%2Eorders").getValue());
    }

    @Test
    void unavailableCatalogRegistersOnlyJsonGauge() {
        Map<String, Gauge<?>> gauges = new HashMap<>();
        FlinkTableMetricsRegistrar.register(
                recordingContext(gauges),
                () ->
                        Collections.singletonList(
                                TableMetrics.unavailable("source", "TABLE_CATALOG_UNAVAILABLE")));
        assertEquals(1, gauges.size());
        assertTrue(gauges.containsKey(TableMetrics.GAUGE));
    }

    @Test
    void tableSuffixesRemainDistinctAfterFlinkMetricNameNormalization() {
        Map<String, Gauge<?>> gauges = new HashMap<>();
        TableMetrics source =
                new TableMetrics("source", Arrays.asList("db.a", "db_a", "db%2Ea", "db:a"));
        FlinkTableMetricsRegistrar.register(
                recordingContext(gauges), () -> Collections.singletonList(source));
        String[] tables = {"db.a", "db_a", "db%2Ea", "db:a"};
        String[] names = {"#db%2Ea", "#db_a", "#db%252Ea", "#db%3Aa"};
        for (int i = 0; i < tables.length; i++) {
            for (int row = 0; row <= i; row++) {
                source.record(tables[i], 4);
            }
            assertEquals(
                    (long) i + 1,
                    gauges.get(MetricNames.SOURCE_RECEIVED_COUNT + names[i]).getValue());
        }
        assertEquals(
                "SourceReceivedCount#db%20a%2Cb",
                FlinkTableMetricsRegistrar.metricName(MetricNames.SOURCE_RECEIVED_COUNT, "db a,b"));
    }

    @Test
    void sourceGaugesUseRealTableNameAndReturnNullOnSupplierFailure() {
        Map<String, Gauge<?>> gauges = new HashMap<>();
        TableMetrics source = new TableMetrics("source", Collections.singletonList("db.events"));
        AtomicReference<List<TableMetrics>> current =
                new AtomicReference<>(Collections.singletonList(source));
        AtomicBoolean fail = new AtomicBoolean();
        FlinkTableMetricsRegistrar.register(
                recordingContext(gauges),
                () -> {
                    if (fail.get()) {
                        throw new IllegalStateException("provider failed");
                    }
                    return current.get();
                });
        source.record("db.events", 4);
        assertEquals(1L, gauges.get(MetricNames.SOURCE_RECEIVED_COUNT + "#db%2Eevents").getValue());
        assertEquals(4L, gauges.get(MetricNames.SOURCE_RECEIVED_BYTES + "#db%2Eevents").getValue());
        assertTrue(gauges.containsKey(MetricNames.SOURCE_RECEIVED_QPS + "#db%2Eevents"));
        assertTrue(
                gauges.containsKey(MetricNames.SOURCE_RECEIVED_BYTES_PER_SECONDS + "#db%2Eevents"));
        current.set(null);
        assertNull(gauges.get(MetricNames.SOURCE_RECEIVED_COUNT + "#db%2Eevents").getValue());
        fail.set(true);
        assertNull(gauges.get(MetricNames.SOURCE_RECEIVED_COUNT + "#db%2Eevents").getValue());
    }

    private static MetricsContext recordingContext(Map<String, Gauge<?>> gauges) {
        MetricsContext context = mock(MetricsContext.class);
        doAnswer(
                        invocation -> {
                            gauges.put(invocation.getArgument(0), invocation.getArgument(1));
                            return invocation.getArgument(1);
                        })
                .when(context)
                .gauge(anyString(), any());
        return context;
    }
}
