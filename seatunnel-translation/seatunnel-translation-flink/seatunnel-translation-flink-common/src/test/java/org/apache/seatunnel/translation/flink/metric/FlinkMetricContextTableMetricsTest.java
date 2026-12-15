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

import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.apache.flink.api.common.JobID;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FlinkMetricContextTableMetricsTest {
    @Test
    void bindsGaugeToRuntimeAttemptAndLeavesOrdinaryGaugesUnchanged() throws Exception {
        StreamingRuntimeContext runtime = mock(StreamingRuntimeContext.class);
        OperatorMetricGroup group = mock(OperatorMetricGroup.class);
        JobID jobId = new JobID();
        when(runtime.getMetricGroup()).thenReturn(group);
        when(runtime.getJobId()).thenReturn(jobId);
        when(runtime.getIndexOfThisSubtask()).thenReturn(3);
        when(runtime.getAttemptNumber()).thenReturn(7);
        FlinkMetricContext context = new FlinkMetricContext(runtime);
        TableMetrics metrics = new TableMetrics("source", Collections.singletonList("db.idle"));
        context.gauge(TableMetrics.GAUGE, metrics::toJson);
        ArgumentCaptor<Gauge> captured = ArgumentCaptor.forClass(Gauge.class);
        verify(group).gauge(eq(TableMetrics.GAUGE), captured.capture());
        // The producing attempt is captured at registration, even if an external view changes.
        when(runtime.getAttemptNumber()).thenReturn(8);
        JsonNode payload = new ObjectMapper().readTree(captured.getValue().getValue().toString());
        assertEquals(jobId.toHexString(), payload.get("jobId").asText());
        assertEquals(3, payload.get("subtaskIndex").asInt());
        assertEquals(7, payload.get("attemptNumber").asInt());
        long firstSample = payload.get("sampledAt").asLong();
        assertTrue(firstSample > 0 && firstSample <= System.currentTimeMillis());
        Thread.sleep(5);
        JsonNode nextSample =
                new ObjectMapper().readTree(captured.getValue().getValue().toString());
        assertTrue(nextSample.get("sampledAt").asLong() > firstSample);
        context.gauge("ordinary", () -> 42);
        verify(group).gauge(eq("ordinary"), captured.capture());
        assertEquals(42, captured.getValue().getValue());
    }

    @Test
    void invalidTablePayloadStillHasAttemptIdentityAndFailsClosed() throws Exception {
        StreamingRuntimeContext runtime = mock(StreamingRuntimeContext.class);
        OperatorMetricGroup group = mock(OperatorMetricGroup.class);
        when(runtime.getMetricGroup()).thenReturn(group);
        when(runtime.getJobId()).thenReturn(new JobID());
        FlinkMetricContext context = new FlinkMetricContext(runtime);
        context.gauge(TableMetrics.GAUGE, () -> "invalid-json");
        ArgumentCaptor<Gauge> captured = ArgumentCaptor.forClass(Gauge.class);
        verify(group).gauge(eq(TableMetrics.GAUGE), captured.capture());
        JsonNode payload = new ObjectMapper().readTree(captured.getValue().getValue().toString());
        assertFalse(payload.get("complete").asBoolean());
        assertEquals("SERIALIZATION_FAILED", payload.get("failureReason").asText());
        assertEquals(0, payload.get("attemptNumber").asInt());
    }

    @Test
    void shards154SourceTablesAndKeepsEachAttemptPayloadWithinWriteUtfLimit() throws Exception {
        List<String> tables =
                IntStream.range(0, 154)
                        .mapToObj(i -> String.format("lsym_scrm_member.member_record_%03d", i))
                        .collect(Collectors.toList());
        verifyShards(tables, 154 * 4);
    }

    @Test
    void shardsLongNamesWithEscapesAndSupplementaryCharacters() throws Exception {
        String longName = String.join("", Collections.nCopies(70, "表😀\"\u0000"));
        List<String> tables =
                IntStream.range(0, 240)
                        .mapToObj(i -> String.format("db.%s%03d", longName, i))
                        .collect(Collectors.toList());
        verifyShards(tables, 0);
    }

    private void verifyShards(List<String> tables, int expectedNativeGauges) throws Exception {
        List<String> reversedTables = new ArrayList<>(tables);
        Collections.reverse(reversedTables);
        TableMetrics metrics = new TableMetrics("source", reversedTables);
        AtomicReference<List<TableMetrics>> current =
                new AtomicReference<>(Collections.singletonList(metrics));
        StreamingRuntimeContext runtime = mock(StreamingRuntimeContext.class);
        OperatorMetricGroup group = mock(OperatorMetricGroup.class);
        JobID jobId = new JobID();
        when(runtime.getMetricGroup()).thenReturn(group);
        when(runtime.getJobId()).thenReturn(jobId);
        when(runtime.getIndexOfThisSubtask()).thenReturn(11);
        when(runtime.getAttemptNumber()).thenReturn(5);

        Map<String, Gauge<?>> gauges = new LinkedHashMap<>();
        doAnswer(
                        call -> {
                            Gauge<?> gauge = call.getArgument(1);
                            gauges.put(call.getArgument(0), gauge);
                            return gauge;
                        })
                .when(group)
                .gauge(anyString(), any());
        FlinkTableMetricsRegistrar.register(new FlinkMetricContext(runtime), current::get);
        List<String> shards =
                gauges.keySet().stream()
                        .filter(name -> name.startsWith(TableMetrics.GAUGE))
                        .collect(Collectors.toList());
        assertTrue(shards.size() > 1);
        assertEquals(expectedNativeGauges, gauges.size() - shards.size());

        ObjectMapper json = new ObjectMapper();
        List<String> sampledTables = new ArrayList<>();
        tables.forEach(table -> metrics.record(table, Long.MAX_VALUE));
        long before = System.currentTimeMillis();
        for (int index = 0; index < shards.size(); index++) {
            String name = shards.get(index);
            assertEquals(TableMetrics.GAUGE + "__" + index + "_of_" + shards.size(), name);
            String raw = gauges.get(name).getValue().toString();
            ByteArrayOutputStream encoded = new ByteArrayOutputStream();
            try (DataOutputStream output = new DataOutputStream(encoded)) {
                output.writeUTF(raw);
            }
            assertTrue(encoded.size() - 2 <= TableMetrics.MAX_PAYLOAD);
            JsonNode shard = json.readTree(raw);
            assertEquals(jobId.toHexString(), shard.get("jobId").asText());
            assertEquals(11, shard.get("subtaskIndex").asInt());
            assertEquals(5, shard.get("attemptNumber").asInt());
            assertTrue(shard.get("sampledAt").asLong() >= before);
            assertTrue(shard.get("sampledAt").asLong() <= System.currentTimeMillis());
            assertEquals(2, shard.get("version").asInt());
            assertTrue(shard.get("complete").asBoolean());
            assertFalse(shard.get("truncated").asBoolean());
            for (JsonNode entry : shard.get("tables")) {
                sampledTables.add(entry.get("table").asText());
                assertEquals(1, entry.get("rows").asLong());
                assertEquals(Long.MAX_VALUE, entry.get("bytes").asLong());
            }
        }
        assertEquals(tables, sampledTables);

        current.set(Collections.singletonList(new TableMetrics("source", tables)));
        for (String name : shards) {
            JsonNode shard = json.readTree(gauges.get(name).getValue().toString());
            assertFalse(shard.get("complete").asBoolean());
            assertEquals("CATALOG_CHANGED", shard.get("failureReason").asText());
            assertEquals(0, shard.get("tables").size());
        }
    }
}
