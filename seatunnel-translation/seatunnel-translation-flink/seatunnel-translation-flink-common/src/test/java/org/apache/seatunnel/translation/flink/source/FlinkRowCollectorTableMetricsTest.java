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

package org.apache.seatunnel.translation.flink.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.api.connector.source.ReaderOutput;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FlinkRowCollectorTableMetricsTest {
    @Test
    void registersGaugeAndCountsOnlySuccessfulDataEmission() throws Exception {
        MetricsContext context = mock(MetricsContext.class);
        Counter sourceBytes = mock(Counter.class);
        Meter byteRate = mock(Meter.class);
        when(context.counter(anyString())).thenReturn(mock(Counter.class));
        when(context.counter(MetricNames.SOURCE_RECEIVED_BYTES)).thenReturn(sourceBytes);
        when(context.meter(anyString())).thenReturn(mock(Meter.class));
        when(context.meter(MetricNames.SOURCE_RECEIVED_BYTES_PER_SECONDS)).thenReturn(byteRate);
        TableMetrics metrics = new TableMetrics("source", Arrays.asList("source.a", "source.idle"));
        FlinkRowCollector collector =
                new FlinkRowCollector(ConfigFactory.empty(), context, metrics);
        verify(context).gauge(eq(TableMetrics.GAUGE), any());
        ReaderOutput<SeaTunnelRow> output = mock(ReaderOutput.class);
        collector.withReaderOutput(output);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        row.setTableId("source.a");
        doAnswer(
                        invocation -> {
                            SeaTunnelRow emitted = invocation.getArgument(0);
                            emitted.setTableId("target.merged");
                            emitted.setField(0, "mutated after source emission");
                            return null;
                        })
                .when(output)
                .collect(row);
        collector.collect(row);
        assertEquals("target.merged", row.getTableId());
        assertTrue(row.getBytesSize() > 4);
        SeaTunnelRow control = new SeaTunnelRow(0);
        control.setOptions(Collections.singletonMap("flush_event", "control"));
        collector.collect(control);
        doThrow(new RuntimeException("downstream rejected")).when(output).collect(row);
        assertThrows(RuntimeException.class, () -> collector.collect(row));
        assertEquals(
                1,
                new ObjectMapper()
                        .readTree(metrics.toJson())
                        .get("tables")
                        .get(0)
                        .get("rows")
                        .asLong());
        assertEquals(
                4,
                new ObjectMapper()
                        .readTree(metrics.toJson())
                        .get("tables")
                        .get(0)
                        .get("bytes")
                        .asLong());
        verify(sourceBytes).inc(4);
        verify(byteRate).markEvent(4);
        verify(sourceBytes, never()).inc(0);
        assertEquals(
                0,
                new ObjectMapper()
                        .readTree(metrics.toJson())
                        .get("tables")
                        .get(1)
                        .get("rows")
                        .asLong());
    }
}
