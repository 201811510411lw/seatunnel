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

package org.apache.seatunnel.connectors.cdc.base.source.enumerator;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.IncrementalSplitReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import io.debezium.relational.TableId;

import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IncrementalSourceEnumeratorCdcProgressTest {

    @Test
    void publishesCurrentPhaseToAllRegisteredReaders() {
        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<SourceSplitBase> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        SplitAssigner splitAssigner = Mockito.mock(SplitAssigner.class);
        Mockito.when(context.registeredReaders()).thenReturn(new HashSet<>(Arrays.asList(0, 1)));
        Mockito.when(splitAssigner.getCdcProgress())
                .thenReturn(new CdcProgressEvent(CdcProgressPhase.SNAPSHOT_WAITING_CHECKPOINT));
        IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(context, splitAssigner);

        enumerator.registerReader(1);
        enumerator.registerReader(0);

        ArgumentCaptor<SourceEvent> event = ArgumentCaptor.forClass(SourceEvent.class);
        Mockito.verify(context, Mockito.times(2))
                .sendEventToSourceReader(Mockito.eq(0), event.capture());
        Mockito.verify(context, Mockito.times(2))
                .sendEventToSourceReader(Mockito.eq(1), event.capture());
        for (SourceEvent value : event.getAllValues()) {
            assertEquals(
                    CdcProgressPhase.SNAPSHOT_WAITING_CHECKPOINT,
                    ((CdcProgressEvent) value).getPhase());
        }
    }

    @Test
    void lateReaderReceivesCurrentPhaseAndSubsequentCheckpointTransition() {
        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<SourceSplitBase> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        SplitAssigner splitAssigner = Mockito.mock(SplitAssigner.class);
        HashSet<Integer> registered = new HashSet<>(Collections.singleton(0));
        Mockito.when(context.registeredReaders()).thenReturn(registered);
        Mockito.when(splitAssigner.getCdcProgress())
                .thenReturn(new CdcProgressEvent(CdcProgressPhase.SNAPSHOT_WAITING_CHECKPOINT));
        IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(context, splitAssigner);

        enumerator.registerReader(0);
        Mockito.verify(context, Mockito.never())
                .sendEventToSourceReader(Mockito.eq(1), Mockito.any(SourceEvent.class));
        registered.add(1);
        enumerator.registerReader(1);
        Mockito.when(splitAssigner.getCdcProgress())
                .thenReturn(new CdcProgressEvent(CdcProgressPhase.INCREMENTAL));
        enumerator.notifyCheckpointComplete(42L);

        ArgumentCaptor<SourceEvent> lateEvents = ArgumentCaptor.forClass(SourceEvent.class);
        Mockito.verify(context, Mockito.times(2))
                .sendEventToSourceReader(Mockito.eq(1), lateEvents.capture());
        assertEquals(
                CdcProgressPhase.SNAPSHOT_WAITING_CHECKPOINT,
                ((CdcProgressEvent) lateEvents.getAllValues().get(0)).getPhase());
        assertEquals(
                CdcProgressPhase.INCREMENTAL,
                ((CdcProgressEvent) lateEvents.getAllValues().get(1)).getPhase());
        ArgumentCaptor<SourceEvent> originalEvents = ArgumentCaptor.forClass(SourceEvent.class);
        Mockito.verify(context, Mockito.times(3))
                .sendEventToSourceReader(Mockito.eq(0), originalEvents.capture());
        assertEquals(
                CdcProgressPhase.INCREMENTAL,
                ((CdcProgressEvent) originalEvents.getAllValues().get(2)).getPhase());
    }

    @Test
    void checkpointsDoNotSendProgressToReaderAfterNoMoreSplits() throws Exception {
        assertFinishedReaderDoesNotReceiveProgress(1);
        assertFinishedReaderDoesNotReceiveProgress(0);
    }

    private static void assertFinishedReaderDoesNotReceiveProgress(int finishedReader)
            throws Exception {
        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<SourceSplitBase> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        SplitAssigner splitAssigner = Mockito.mock(SplitAssigner.class);
        Mockito.when(context.currentParallelism()).thenReturn(2);
        Mockito.when(context.registeredReaders()).thenReturn(new HashSet<>(Arrays.asList(0, 1)));
        Mockito.when(splitAssigner.getCdcProgress())
                .thenReturn(new CdcProgressEvent(CdcProgressPhase.INCREMENTAL));
        Optional<SourceSplitBase> activeSplit = Optional.of(Mockito.mock(SourceSplitBase.class));
        Mockito.when(splitAssigner.getNext())
                .thenReturn(
                        finishedReader == 0 ? Optional.empty() : activeSplit,
                        finishedReader == 0 ? activeSplit : Optional.empty(),
                        Optional.empty());
        IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(context, splitAssigner);
        enumerator.registerReader(0);
        enumerator.registerReader(1);
        enumerator.handleSourceEvent(0, new IncrementalSplitReportEvent(Collections.emptyList()));
        enumerator.handleSourceEvent(1, new IncrementalSplitReportEvent(Collections.emptyList()));
        enumerator.handleSplitRequest(0);
        enumerator.handleSplitRequest(1);
        enumerator.run();
        Mockito.verify(context).signalNoMoreSplits(finishedReader);
        Mockito.clearInvocations(context);

        // Flink keeps the finished reader registered. A new operator event to it has no recipient
        // and can make the coordinator checkpoint fail while waiting for event acknowledgements.
        enumerator.snapshotState(42L);
        enumerator.notifyCheckpointComplete(42L);
        enumerator.handleSplitRequest(finishedReader);
        Mockito.verify(context, Mockito.never())
                .sendEventToSourceReader(Mockito.eq(finishedReader), Mockito.any(SourceEvent.class));
        Mockito.verify(context, Mockito.never()).signalNoMoreSplits(finishedReader);
        Mockito.verify(context, Mockito.times(2))
                .sendEventToSourceReader(
                        Mockito.eq(1 - finishedReader), Mockito.any(CdcProgressEvent.class));

        // A replacement attempt must receive current phase evidence again.
        Mockito.clearInvocations(context);
        enumerator.registerReader(finishedReader);
        Mockito.verify(context)
                .sendEventToSourceReader(
                        Mockito.eq(finishedReader), Mockito.any(CdcProgressEvent.class));
    }

    @Test
    void outwardProgressStopsPublishingSplitSummaryAfterAssignerCleanup() {
        TableId table1 = TableId.parse("db1.table1");
        TableId table2 = TableId.parse("db1.table2");
        Map<String, SnapshotSplit> assignedSplits =
                Stream.of(
                                split("db1.table1.1", table1),
                                split("db1.table1.2", table1),
                                split("db1.table2.1", table2),
                                split("db1.table2.2", table2))
                        .collect(Collectors.toMap(SnapshotSplit::splitId, value -> value));
        Map<String, SnapshotSplitWatermark> completedOffsets =
                assignedSplits.keySet().stream()
                        .map(
                                splitId ->
                                        new AbstractMap.SimpleEntry<>(
                                                splitId,
                                                new SnapshotSplitWatermark(null, null, null)))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        SnapshotPhaseState snapshotPhaseState =
                new SnapshotPhaseState(
                        Arrays.asList(table1, table2),
                        Collections.emptyList(),
                        assignedSplits,
                        completedOffsets,
                        true,
                        Collections.emptyList(),
                        false,
                        false);
        HybridPendingSplitsState checkpointState =
                new HybridPendingSplitsState(snapshotPhaseState, null);
        SplitAssigner.Context assignerContext =
                new SplitAssigner.Context<>(
                        null, Collections.emptySet(), assignedSplits, completedOffsets);
        HybridSplitAssigner splitAssigner =
                new HybridSplitAssigner<>(assignerContext, 1, 1, checkpointState, null, null);
        splitAssigner
                .getIncrementalSplitAssigner()
                .registerAssignedSplits(
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Arrays.asList(table1, table2),
                                        null,
                                        null,
                                        Collections.emptyList())));

        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<SourceSplitBase> runtimeContext =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(runtimeContext.registeredReaders()).thenReturn(Collections.singleton(0));
        IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(runtimeContext, splitAssigner);

        enumerator.registerReader(0);
        enumerator.handleSourceEvent(
                0, new CompletedSnapshotPhaseEvent(Collections.singletonList(table1)));

        ArgumentCaptor<SourceEvent> event = ArgumentCaptor.forClass(SourceEvent.class);
        Mockito.verify(runtimeContext, Mockito.times(2))
                .sendEventToSourceReader(Mockito.eq(0), event.capture());
        String beforeCleanup = ((CdcProgressEvent) event.getAllValues().get(0)).toJson();
        String afterCleanup = ((CdcProgressEvent) event.getAllValues().get(1)).toJson();
        assertTrue(beforeCleanup.contains("\"splitProgressAvailable\":true"));
        assertTrue(beforeCleanup.contains("\"totalSplits\":4"));
        assertTrue(afterCleanup.contains("\"splitProgressAvailable\":false"));
        assertFalse(afterCleanup.contains("\"splitSummary\""));
    }

    @Test
    void restoresCheckpointConfirmedPhaseAcrossParallelismChanges() {
        assertRestoredPhase(false, 2, CdcProgressPhase.SNAPSHOT_WAITING_CHECKPOINT);
        assertRestoredPhase(true, 4, CdcProgressPhase.INCREMENTAL);
    }

    private static void assertRestoredPhase(
            boolean assignerCompleted, int restoredParallelism, CdcProgressPhase expectedPhase) {
        TableId table = TableId.parse("sales.orders");
        SnapshotSplit assignedSplit = split("sales.orders.0", table);
        Map<String, SnapshotSplit> assignedSplits =
                Collections.singletonMap(assignedSplit.splitId(), assignedSplit);
        Map<String, SnapshotSplitWatermark> completedOffsets =
                Collections.singletonMap(
                        assignedSplit.splitId(), new SnapshotSplitWatermark(null, null, null));
        SnapshotPhaseState snapshotPhaseState =
                new SnapshotPhaseState(
                        Collections.singletonList(table),
                        Collections.emptyList(),
                        assignedSplits,
                        completedOffsets,
                        assignerCompleted,
                        Collections.emptyList(),
                        false,
                        false);
        SplitAssigner.Context assignerContext =
                new SplitAssigner.Context<>(
                        null, Collections.singleton(table), assignedSplits, completedOffsets);
        HybridSplitAssigner splitAssigner =
                new HybridSplitAssigner<>(
                        assignerContext,
                        restoredParallelism,
                        1,
                        new HybridPendingSplitsState(snapshotPhaseState, null),
                        null,
                        null);

        @SuppressWarnings("unchecked")
        SourceSplitEnumerator.Context<SourceSplitBase> runtimeContext =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(runtimeContext.registeredReaders()).thenReturn(Collections.singleton(0));
        IncrementalSourceEnumerator enumerator =
                new IncrementalSourceEnumerator(runtimeContext, splitAssigner);

        enumerator.registerReader(0);

        ArgumentCaptor<SourceEvent> event = ArgumentCaptor.forClass(SourceEvent.class);
        Mockito.verify(runtimeContext).sendEventToSourceReader(Mockito.eq(0), event.capture());
        assertEquals(expectedPhase, ((CdcProgressEvent) event.getValue()).getPhase());
    }

    private static SnapshotSplit split(String id, TableId tableId) {
        return new SnapshotSplit(id, tableId, null, null, null);
    }
}
