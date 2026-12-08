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

package org.apache.seatunnel.connectors.cdc.base.source.reader;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.Gauge;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.ThreadSafeCounter;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IncrementalSourceRecordEmitterDelayTest {
    @Test
    void successfulEventKeepsItsMeasuredDelayWhenGaugeIsReadLater() throws Exception {
        AtomicLong clock = new AtomicLong(123000L);
        Fixture f = new Fixture(clock);
        JsonNode first = f.payload();
        assertEquals("NO_EVENT_YET", first.path("status").asText());
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "c")), f.output, f.state);
        JsonNode observed = f.payload();
        assertEquals("EVENT_OBSERVED", observed.path("status").asText());
        assertEquals(3000L, observed.path("lastEventDelayMs").asLong());
        assertEquals(1L, observed.path("eventSequence").asLong());
        assertEquals(1000, observed.path("eventTimePrecisionMs").asInt());
        assertEquals("MYSQL_CDC_RECORD_DESERIALIZE_RETURN", observed.path("boundary").asText());
        clock.set(999000L);
        assertEquals(3000L, f.payload().path("lastEventDelayMs").asLong());
        assertEquals(123000L, f.payload().path("lastEventProcessedAtMs").asLong());
        verify(f.output).collect("row");
    }

    @Test
    void realZeroAndFutureClockAreDifferentFromMissingTimestamp() throws Exception {
        Fixture f = new Fixture(new AtomicLong(120000L));
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "u")), f.output, f.state);
        assertEquals("EVENT_OBSERVED", f.payload().path("status").asText());
        assertEquals(0L, f.payload().path("lastEventDelayMs").asLong());
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(121000L, "d")), f.output, f.state);
        assertEquals("CLOCK_ANOMALY", f.payload().path("status").asText());
        assertTrue(f.payload().path("lastEventDelayMs").isNull());
        f.emitter.emitRecord(SourceRecords.fromSingleRecord(event(null, "c")), f.output, f.state);
        assertEquals("TIMESTAMP_UNAVAILABLE", f.payload().path("status").asText());
        assertTrue(f.payload().path("lastEventDelayMs").isNull());
    }

    @Test
    void snapshotPhaseDoesNotPublishAnIncrementalDelayIncludingIdleReaders() throws Exception {
        Fixture f = new Fixture(new AtomicLong(123000L));
        f.emitter.observeCdcPhase(
                org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase.SNAPSHOT);
        assertEquals("SNAPSHOT_NOT_APPLICABLE", f.payload().path("status").asText());
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "r")), f.output, f.state);
        assertEquals(0L, f.payload().path("eventSequence").asLong());
        assertTrue(f.payload().path("lastEventDelayMs").isNull());
        f.emitter.observeCdcPhase(
                org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase.INCREMENTAL);
        assertEquals("NO_EVENT_YET", f.payload().path("status").asText());
    }

    @Test
    void snapshotBackfillIsNotAValidIncrementalSample() throws Exception {
        Fixture f = new Fixture(new AtomicLong(123000L));
        f.state.setEnterPureIncrementPhase(false);
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "u")), f.output, f.state);
        assertEquals("SNAPSHOT_NOT_APPLICABLE", f.payload().path("status").asText());
        assertEquals(0L, f.payload().path("eventSequence").asLong());
    }

    @Test
    void filteredEventsAndFailedOutputDoNotAdvanceTheBoundary() throws Exception {
        Fixture f = new Fixture(new AtomicLong(123000L));
        doNothing().when(f.schema).deserialize(any(), any());
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "u")), f.output, f.state);
        assertEquals(0L, f.payload().path("eventSequence").asLong());
        doAnswer(
                        i -> {
                            ((Collector<String>) i.getArgument(1)).collect("row");
                            return null;
                        })
                .when(f.schema)
                .deserialize(any(), any());
        doThrow(new IllegalStateException("downstream failed")).when(f.output).collect("row");
        assertThrows(
                IllegalStateException.class,
                () ->
                        f.emitter.emitRecord(
                                SourceRecords.fromSingleRecord(event(120000L, "u")),
                                f.output,
                                f.state));
        assertEquals(0L, f.payload().path("eventSequence").asLong());
    }

    @Test
    void nonMysqlReaderExplicitlyDeclinesDelayCapability() throws Exception {
        CdcDelayMetrics metrics = new CdcDelayMetrics(false, () -> 123000L);
        JsonNode value = new ObjectMapper().readTree(metrics.json());
        assertEquals("UNSUPPORTED", value.path("status").asText());
        assertTrue(value.path("lastEventDelayMs").isNull());
    }

    @Test
    void snapshotRoundTripRetainsAttemptSequenceAndLastIncrementalEvidence() throws Exception {
        Fixture f = new Fixture(new AtomicLong(123000L));
        f.emitter.emitRecord(
                SourceRecords.fromSingleRecord(event(120000L, "c")), f.output, f.state);
        f.emitter.observeCdcPhase(
                org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase.SNAPSHOT);
        assertEquals("SNAPSHOT_NOT_APPLICABLE", f.payload().path("status").asText());
        assertEquals(1L, f.payload().path("eventSequence").asLong());
        assertTrue(f.payload().path("lastEventDelayMs").isNull());
        f.emitter.observeCdcPhase(
                org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase.INCREMENTAL);
        assertEquals("EVENT_OBSERVED", f.payload().path("status").asText());
        assertEquals(1L, f.payload().path("eventSequence").asLong());
        assertEquals(3000L, f.payload().path("lastEventDelayMs").asLong());
    }

    private static SourceRecord event(Long sourceTime, String operation) {
        Schema source = SchemaBuilder.struct().field("ts_ms", Schema.OPTIONAL_INT64_SCHEMA).build();
        Schema envelope =
                SchemaBuilder.struct()
                        .field("source", source)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .field("op", Schema.STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(envelope)
                        .put("source", new Struct(source).put("ts_ms", sourceTime))
                        .put("ts_ms", 121000L)
                        .put("op", operation);
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.singletonMap("position", "1"),
                "test",
                null,
                null,
                null,
                envelope,
                value);
    }

    private static final class Fixture {
        final Map<String, Gauge<?>> gauges = new HashMap<>();
        final Collector<String> output = mock(Collector.class);
        final IncrementalSplitState state =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental",
                                Collections.emptyList(),
                                null,
                                null,
                                Collections.emptyList()));
        final IncrementalSourceRecordEmitter<String> emitter;
        final DebeziumDeserializationSchema<String> schema =
                mock(DebeziumDeserializationSchema.class);

        Fixture(AtomicLong clock) throws Exception {
            MetricsContext metrics = mock(MetricsContext.class);
            when(metrics.counter(anyString()))
                    .thenAnswer(i -> new ThreadSafeCounter(i.getArgument(0)));
            doAnswer(
                            i -> {
                                gauges.put(i.getArgument(0), i.getArgument(1));
                                return i.getArgument(1);
                            })
                    .when(metrics)
                    .gauge(anyString(), any());
            SourceReader.Context context = mock(SourceReader.Context.class);
            when(context.getMetricsContext()).thenReturn(metrics);
            when(context.getEventListener())
                    .thenReturn(mock(org.apache.seatunnel.api.event.EventListener.class));
            OffsetFactory factory = mock(OffsetFactory.class);
            when(factory.specific(anyMap())).thenReturn(mock(Offset.class));
            doAnswer(
                            i -> {
                                ((Collector<String>) i.getArgument(1)).collect("row");
                                return null;
                            })
                    .when(schema)
                    .deserialize(any(), any());
            emitter =
                    new IncrementalSourceRecordEmitter<>(
                            schema, factory, context, true, clock::get);
        }

        JsonNode payload() throws Exception {
            return new ObjectMapper()
                    .readTree(String.valueOf(gauges.get("chronoforgeCdcDelay").getValue()));
        }
    }
}
