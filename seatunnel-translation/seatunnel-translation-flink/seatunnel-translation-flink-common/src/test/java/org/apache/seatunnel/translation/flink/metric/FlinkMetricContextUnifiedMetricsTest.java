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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.apache.flink.api.common.JobID;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FlinkMetricContextUnifiedMetricsTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void tableAndDelayGaugesCoexistWithStableIdentityAndIndependentFailures(boolean delayFirst)
            throws Exception {
        StreamingRuntimeContext runtime = mock(StreamingRuntimeContext.class);
        OperatorMetricGroup group = mock(OperatorMetricGroup.class);
        JobID jobId = new JobID();
        when(runtime.getMetricGroup()).thenReturn(group);
        when(runtime.getJobId()).thenReturn(jobId);
        when(runtime.getIndexOfThisSubtask()).thenReturn(3);
        when(runtime.getAttemptNumber()).thenReturn(7);
        Map<String, Gauge<?>> gauges = new HashMap<>();
        doAnswer(
                        invocation -> {
                            gauges.put(invocation.getArgument(0), invocation.getArgument(1));
                            return invocation.getArgument(1);
                        })
                .when(group)
                .gauge(anyString(), any(Gauge.class));

        FlinkMetricContext context = new FlinkMetricContext(runtime);
        TableMetrics source = new TableMetrics("source", Collections.singletonList("db.orders"));
        AtomicReference<String> delay =
                new AtomicReference<>(
                        "{\"version\":1,\"complete\":true,\"lastEventDelayMs\":120,"
                                + "\"sourceKind\":\"MYSQL_CDC\",\"phase\":\"INCREMENTAL\","
                                + "\"status\":\"EVENT_OBSERVED\",\"eventSequence\":1,"
                                + "\"jobId\":\"stale\",\"subtaskIndex\":99,"
                                + "\"attemptNumber\":99,\"sampledAt\":1}");
        if (delayFirst) {
            context.gauge("chronoforgeCdcDelay", delay::get);
        }
        FlinkTableMetricsRegistrar.register(context, () -> Collections.singletonList(source));
        if (!delayFirst) {
            context.gauge("chronoforgeCdcDelay", delay::get);
        }
        context.gauge("ordinary", () -> 42);
        source.record("db.orders", 24);

        // Both payloads must retain the producing attempt, even after the runtime view changes.
        when(runtime.getJobId()).thenReturn(new JobID());
        when(runtime.getIndexOfThisSubtask()).thenReturn(4);
        when(runtime.getAttemptNumber()).thenReturn(8);
        ObjectMapper json = new ObjectMapper();
        long beforeRead = System.currentTimeMillis();
        JsonNode tables = json.readTree(gauges.get(TableMetrics.GAUGE).getValue().toString());
        JsonNode cdc = json.readTree(gauges.get("chronoforgeCdcDelay").getValue().toString());
        long afterRead = System.currentTimeMillis();
        for (JsonNode payload : Arrays.asList(tables, cdc)) {
            assertEquals(jobId.toHexString(), payload.get("jobId").asText());
            assertEquals(3, payload.get("subtaskIndex").asInt());
            assertEquals(7, payload.get("attemptNumber").asInt());
            assertTrue(payload.get("sampledAt").asLong() >= beforeRead);
            assertTrue(payload.get("sampledAt").asLong() <= afterRead);
            assertTrue(payload.get("complete").asBoolean());
        }
        assertEquals(2, tables.get("version").asInt());
        assertEquals("db.orders", tables.get("tables").get(0).get("table").asText());
        assertEquals(1L, tables.get("tables").get(0).get("rows").asLong());
        assertEquals(1, cdc.get("version").asInt());
        assertEquals(120L, cdc.get("lastEventDelayMs").asLong());
        String countMetric =
                FlinkTableMetricsRegistrar.metricName(
                        MetricNames.SOURCE_RECEIVED_COUNT, "db.orders");
        assertEquals(1L, gauges.get(countMetric).getValue());
        assertEquals(42, gauges.get("ordinary").getValue());

        // A rejected delay payload must not poison the registered table provider or scalars.
        delay.set(String.join("", Collections.nCopies(4097, " ")) + "{}");
        source.record("db.orders", 8);
        JsonNode failed =
                json.readTree(gauges.get("chronoforgeCdcDelay").getValue().toString());
        assertEquals(1, failed.get("version").asInt());
        assertFalse(failed.get("complete").asBoolean());
        assertEquals("SERIALIZATION_FAILED", failed.get("failureCode").asText());
        assertFalse(failed.has("failureReason"));
        assertEquals(jobId.toHexString(), failed.get("jobId").asText());
        assertEquals(3, failed.get("subtaskIndex").asInt());
        assertEquals(7, failed.get("attemptNumber").asInt());
        tables = json.readTree(gauges.get(TableMetrics.GAUGE).getValue().toString());
        assertTrue(tables.get("complete").asBoolean());
        assertEquals(2L, tables.get("tables").get(0).get("rows").asLong());
        assertEquals(32L, tables.get("tables").get(0).get("bytes").asLong());
        assertEquals(2L, gauges.get(countMetric).getValue());
    }
}
