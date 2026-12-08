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

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.schema.event.FlushEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;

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

class FlinkSinkWriterTableMetricsTest {
    @Test
    void successfulWriteUsesPreWriteBytesWithoutCachingInputRow() throws Exception {
        MetricsContext metrics = mock(MetricsContext.class);
        Counter byteCount = mock(Counter.class);
        Meter byteRate = mock(Meter.class);
        when(metrics.counter(anyString())).thenReturn(mock(Counter.class));
        when(metrics.counter(MetricNames.SINK_WRITE_BYTES)).thenReturn(byteCount);
        when(metrics.meter(anyString())).thenReturn(mock(Meter.class));
        when(metrics.meter(MetricNames.SINK_WRITE_BYTES_PER_SECONDS)).thenReturn(byteRate);
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        when(context.getMetricsContext()).thenReturn(metrics);
        SinkWriter<SeaTunnelRow, String, String> delegate = mock(SinkWriter.class);
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(delegate, 1L, context);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        doAnswer(
                        invocation -> {
                            row.setField(0, "mutated in writer");
                            return null;
                        })
                .when(delegate)
                .write(row);

        writer.write(row, null);

        verify(byteCount).inc(4);
        verify(byteRate).markEvent(4);
        assertTrue(row.getBytesSize() > 4);
    }

    @Test
    void controlEventsNeverReachDataWriter() throws Exception {
        MetricsContext metrics = mock(MetricsContext.class);
        Counter byteCount = mock(Counter.class);
        Meter byteRate = mock(Meter.class);
        when(metrics.counter(anyString())).thenReturn(mock(Counter.class));
        when(metrics.counter(MetricNames.SINK_WRITE_BYTES)).thenReturn(byteCount);
        when(metrics.meter(anyString())).thenReturn(mock(Meter.class));
        when(metrics.meter(MetricNames.SINK_WRITE_BYTES_PER_SECONDS)).thenReturn(byteRate);
        SinkWriter.Context context = mock(SinkWriter.Context.class);
        when(context.getMetricsContext()).thenReturn(metrics);
        SinkWriter<SeaTunnelRow, String, String> delegate = mock(SinkWriter.class);
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(delegate, 1L, context);
        verify(metrics).gauge(eq(TableMetrics.GAUGE), any());
        SeaTunnelRow flush = new SeaTunnelRow(0);
        flush.setOptions(Collections.singletonMap("flush_event", mock(FlushEvent.class)));
        writer.write(flush, null);
        SeaTunnelRow schema = new SeaTunnelRow(0);
        schema.setOptions(
                Collections.singletonMap("schema_change_event", mock(SchemaChangeEvent.class)));
        writer.write(schema, null);
        verify(delegate, never()).write(any());
        verify(byteCount, never()).inc(0);
        verify(byteRate, never()).markEvent(0);

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        row.setTableId("source.orders");
        doThrow(new IOException("write failed")).when(delegate).write(row);
        assertThrows(IOException.class, () -> writer.write(row, null));
        verify(byteCount, never()).inc(4);
        verify(byteRate, never()).markEvent(4);
    }
}
