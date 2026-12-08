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

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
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
}
