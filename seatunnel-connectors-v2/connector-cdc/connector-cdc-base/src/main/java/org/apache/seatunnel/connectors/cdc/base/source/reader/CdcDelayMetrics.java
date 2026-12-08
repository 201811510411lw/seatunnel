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

import org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressPhase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.function.LongSupplier;

import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getMessageTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isDataChangeRecord;

/** Attempt-local evidence; never changes offsets, checkpoint state or business output. */
final class CdcDelayMetrics {
    private final boolean mysql;
    private final LongSupplier clock;
    private String phase = "UNKNOWN";
    private String status;
    private String failureCode;
    private long sequence;
    private Long sourceTime;
    private Long processedAt;
    private Long delay;
    private boolean complete = true;

    CdcDelayMetrics(boolean mysql, LongSupplier clock) {
        this.mysql = mysql;
        this.clock = clock;
        this.status = mysql ? "NO_EVENT_YET" : "UNSUPPORTED";
        this.failureCode = mysql ? null : "CDC_DELAY_UNSUPPORTED";
    }

    synchronized void phase(CdcProgressPhase next) {
        if (!mysql) {
            return;
        }
        // Project snapshot applicability without losing the last incremental evidence or
        // resetting an attempt-local sequence when newly discovered tables take a snapshot.
        phase = next == CdcProgressPhase.INCREMENTAL ? "INCREMENTAL" : "SNAPSHOT";
    }

    synchronized void record(SourceRecord record, SourceSplitStateBase split) {
        if (!mysql || !complete) {
            return;
        }
        try {
            if (!isDataChangeRecord(record)) {
                return;
            }
            String op = ((Struct) record.value()).getString("op");
            if ("r".equals(op)
                    || !split.isIncrementalSplitState()
                    || !split.asIncrementalSplitState().isEnterPureIncrementPhase()) {
                phase(CdcProgressPhase.SNAPSHOT);
                return;
            }
            // Only real binlog DML. Heartbeats, schema events and filtered records are not samples.
            if (!"c".equals(op) && !"u".equals(op) && !"d".equals(op)) {
                return;
            }
            phase = "INCREMENTAL";
            if (sequence == Long.MAX_VALUE) {
                complete = false;
                clear("UNSUPPORTED", "EVENT_SEQUENCE_OVERFLOW");
                return;
            }
            sequence++;
            long now = clock.getAsLong();
            Long timestamp = getMessageTimestamp(record);
            sourceTime = timestamp != null && timestamp > 0 ? timestamp : null;
            processedAt = now;
            delay = null;
            if (now <= 0) {
                complete = false;
                clear("UNSUPPORTED", "SOURCE_METADATA_UNAVAILABLE");
            } else if (sourceTime == null) {
                status = "TIMESTAMP_UNAVAILABLE";
                failureCode = "TIMESTAMP_UNAVAILABLE";
            } else if (sourceTime > now) {
                status = "CLOCK_ANOMALY";
                failureCode = "CLOCK_ANOMALY";
            } else {
                delay = now - sourceTime;
                status = "EVENT_OBSERVED";
                failureCode = null;
            }
        } catch (RuntimeException invalid) {
            complete = false;
            clear("UNSUPPORTED", "SOURCE_METADATA_UNAVAILABLE");
        }
    }

    private void clear(String value, String code) {
        status = value;
        failureCode = code;
        sourceTime = null;
        processedAt = null;
        delay = null;
    }

    synchronized String json() {
        boolean snapshot = mysql && complete && "SNAPSHOT".equals(phase);
        String visibleStatus = snapshot ? "SNAPSHOT_NOT_APPLICABLE" : status;
        String visibleFailure = snapshot ? null : failureCode;
        // Only constants and bounded primitive values, never records, table names or credentials.
        return "{\"version\":1,\"complete\":"
                + complete
                + ",\"sourceKind\":\""
                + (mysql ? "MYSQL_CDC" : "UNKNOWN")
                + "\",\"boundary\":\"MYSQL_CDC_RECORD_DESERIALIZE_RETURN\""
                + ",\"eventTimeSource\":\"MYSQL_BINLOG_HEADER_TIMESTAMP_SECONDS\""
                + ",\"eventTimePrecisionMs\":1000,\"phase\":\""
                + phase
                + "\",\"eventSequence\":"
                + sequence
                + ",\"lastEventSourceTimestampMs\":"
                + (snapshot ? null : sourceTime)
                + ",\"lastEventProcessedAtMs\":"
                + (snapshot ? null : processedAt)
                + ",\"lastEventDelayMs\":"
                + (snapshot ? null : delay)
                + ",\"status\":\""
                + visibleStatus
                + "\",\"failureCode\":"
                + (visibleFailure == null ? "null" : "\"" + visibleFailure + "\"")
                + "}";
    }
}
