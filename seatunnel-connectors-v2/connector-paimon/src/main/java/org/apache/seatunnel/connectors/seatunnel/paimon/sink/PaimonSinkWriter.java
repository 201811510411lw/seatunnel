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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;
import org.apache.seatunnel.api.common.metrics.TableMetricsProvider;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.security.PaimonSecurityContext;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssigner;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonWriteRouting;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.RowAssignerChannelComputer;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.schema.handler.AlterPaimonTableSchemaEventHandler;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;
import org.apache.seatunnel.connectors.seatunnel.paimon.utils.RowConverter;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWrite;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.SnapshotManager;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.apache.paimon.disk.IOManagerImpl.splitPaths;

@Slf4j
public class PaimonSinkWriter
        implements SinkWriter<SeaTunnelRow, PaimonCommitInfo, PaimonSinkState>,
                SupportMultiTableSinkWriter<Void>,
                SupportSchemaEvolutionSinkWriter,
                TableMetricsProvider {

    private final TableMetrics tableMetrics;

    private final String metricsTable;

    private final PaimonCommitMetrics commitMetrics;

    private final String commitUser;

    private FileStoreTable paimonTable;

    private final IOManagerImpl ioManager;

    private TableWrite tableWrite;

    private final List<CommitMessage> committables = new ArrayList<>();

    private SeaTunnelRowType seaTunnelRowType;

    private org.apache.seatunnel.api.table.catalog.TableSchema sourceTableSchema;

    private TableSchema sinkPaimonTableSchema;

    private final boolean dynamicBucket;

    private final PaimonBucketAssignerFactory paimonBucketAssignerFactory;

    private final PaimonCatalog paimonCatalog;

    private final TablePath paimonTablePath;

    private final PaimonSinkConfig paimonSinkConfig;

    private final TableSchemaChangeEventDispatcher TABLE_SCHEMACHANGER =
            new TableSchemaChangeEventDispatcher();

    private final JobContext jobContext;

    private final RowAssignerChannelComputer rowAssignerChannelComputer;

    private final int parallelism;

    private final int taskIndex;

    private final Set<PaimonBucketAssigner> bucketAssigners = new HashSet<>();

    private PaimonWriteRouting writeRouting;

    private String recoveryCommitUser;

    private long recoveryCheckpointId;

    public void setWriteRouting(PaimonWriteRouting writeRouting) {
        this.writeRouting = writeRouting;
    }

    void deferRecoveryUntilGlobalCommit(PaimonSinkState state) {
        // Global recovery confirms even an empty latest boundary: earlier nonempty checkpoints
        // can still be pending outside writer state. Only then is it safe to reopen TableWrite.
        recoveryCommitUser = state.getCommitUser();
        recoveryCheckpointId = state.getCheckpointId();
        commitMetrics.restoredBoundary(state.getCheckpointId());
        tableWriteClose(tableWrite);
        tableWrite = null;
    }

    private void awaitRecoveredGlobalCommit() throws IOException {
        if (recoveryCommitUser == null) {
            return;
        }
        SnapshotManager snapshotManager = paimonTable.snapshotManager();
        awaitRecoveredGlobalCommit(
                recoveryCommitUser,
                recoveryCheckpointId,
                paimonTable.coreOptions().commitTimeout(),
                () ->
                        PaimonSecurityContext.runSecured(
                                () -> {
                                    snapshotManager.invalidateCache();
                                    return snapshotManager.latestSnapshotOfUser(recoveryCommitUser);
                                }),
                System::nanoTime,
                TimeUnit.NANOSECONDS::sleep);
        newTableWrite();
        recoveryCommitUser = null;
    }

    @VisibleForTesting
    static void awaitRecoveredGlobalCommit(
            String commitUser,
            long checkpointId,
            long timeoutMillis,
            Callable<Optional<Snapshot>> snapshotLookup,
            LongSupplier nanoTime,
            RecoveryWait wait)
            throws IOException {
        // Paimon uses Long.MAX_VALUE when commit.timeout is absent. An unrelated short cap can
        // cancel a valid global recovery while its ordered, per-table commits are still
        // progressing.
        // The budget limits polling, not an in-flight storage call; task cancellation and storage
        // timeouts remain responsible for interrupting that call.
        boolean unbounded = timeoutMillis == Long.MAX_VALUE;
        long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMillis));
        long started = nanoTime.getAsLong();
        long lastWaitLog = started;
        boolean waitLogged = false;
        while (true) {
            checkRecoveryInterrupted();
            Optional<Snapshot> snapshot;
            try {
                snapshot = snapshotLookup.call();
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new IOException("Unable to verify recovered Paimon global commit", failure);
            }
            checkRecoveryInterrupted();
            if (snapshot.isPresent()
                    && commitUser.equals(snapshot.get().commitUser())
                    && snapshot.get().commitIdentifier() >= checkpointId) {
                return;
            }
            long now = nanoTime.getAsLong();
            long elapsedNanos = now - started;
            if (!waitLogged || now - lastWaitLog >= TimeUnit.SECONDS.toNanos(30)) {
                log.info(
                        "Waiting for recovered Paimon global commit: commitUser={}, "
                                + "requiredCheckpoint={}, lastConfirmedCheckpoint={}, "
                                + "elapsedMillis={}, timeoutMillis={}",
                        commitUser,
                        checkpointId,
                        snapshot.map(Snapshot::commitIdentifier).orElse(-1L),
                        TimeUnit.NANOSECONDS.toMillis(elapsedNanos),
                        unbounded ? "unbounded" : Math.max(0L, timeoutMillis));
                lastWaitLog = now;
                waitLogged = true;
            }
            long remainingNanos = unbounded ? Long.MAX_VALUE : timeoutNanos - elapsedNanos;
            if (remainingNanos <= 0) {
                throw new IOException(
                        "Timed out waiting for Paimon global commit at checkpoint "
                                + checkpointId
                                + "; last confirmed checkpoint="
                                + snapshot.map(Snapshot::commitIdentifier).orElse(-1L)
                                + "; refusing to write or checkpoint incomplete recovery");
            }
            try {
                wait.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(50), remainingNanos));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(
                        "Interrupted while waiting for Paimon global commit", interrupted);
            }
        }
    }

    private static void checkRecoveryInterrupted() throws IOException {
        if (Thread.currentThread().isInterrupted()) {
            throw new IOException(
                    "Interrupted while waiting for Paimon global commit",
                    new InterruptedException());
        }
    }

    @FunctionalInterface
    interface RecoveryWait {
        void sleep(long nanos) throws InterruptedException;
    }

    public PaimonSinkWriter(
            Context context,
            ReadonlyConfig readonlyConfig,
            CatalogTable catalogTable,
            Table paimonFileStoretable,
            String commitUser,
            JobContext jobContext,
            PaimonSinkConfig paimonSinkConfig,
            PaimonHadoopConfiguration paimonHadoopConfiguration,
            PaimonBucketAssignerFactory paimonBucketAssignerFactory) {
        this.sourceTableSchema = catalogTable.getTableSchema();
        this.seaTunnelRowType = this.sourceTableSchema.toPhysicalRowDataType();
        this.jobContext = jobContext;
        this.paimonTablePath = catalogTable.getTablePath();
        this.metricsTable =
                TablePath.of(paimonTablePath.getDatabaseName(), paimonTablePath.getTableName())
                        .getFullName();
        this.tableMetrics =
                new TableMetrics("sink", java.util.Collections.singletonList(metricsTable));
        this.paimonCatalog = PaimonCatalog.loadPaimonCatalog(readonlyConfig);
        this.paimonCatalog.open();
        this.paimonTable = (FileStoreTable) paimonFileStoretable;
        this.commitUser = commitUser;
        this.commitMetrics =
                new PaimonCommitMetrics(
                        tableMetrics,
                        metricsTable,
                        commitUser,
                        () ->
                                PaimonSecurityContext.runSecured(
                                        () -> {
                                            SnapshotManager manager =
                                                    this.paimonTable.snapshotManager();
                                            manager.invalidateCache();
                                            return manager.latestSnapshotOfUser(commitUser);
                                        }));
        CoreOptions.ChangelogProducer changelogProducer =
                this.paimonTable.coreOptions().changelogProducer();
        if (Objects.nonNull(paimonSinkConfig.getChangelogProducer())
                && changelogProducer != paimonSinkConfig.getChangelogProducer()) {
            log.warn(
                    "configured the props named 'changelog-producer' which is not compatible with the options in table , so it will use the table's 'changelog-producer'");
        }
        this.rowAssignerChannelComputer =
                new RowAssignerChannelComputer(
                        paimonTable.schema(), context.getNumberOfParallelSubtasks());
        rowAssignerChannelComputer.setup(context.getNumberOfParallelSubtasks());
        this.paimonBucketAssignerFactory = paimonBucketAssignerFactory;
        this.parallelism = context.getNumberOfParallelSubtasks();
        this.taskIndex = context.getIndexOfSubtask();
        this.paimonSinkConfig = paimonSinkConfig;
        this.sinkPaimonTableSchema = this.paimonTable.schema();
        this.ioManager =
                (IOManagerImpl)
                        IOManager.create(splitPaths(paimonSinkConfig.getChangelogTmpPath()));
        this.newTableWrite();
        BucketMode bucketMode = this.paimonTable.bucketMode();
        // https://paimon.apache.org/docs/master/primary-key-table/data-distribution/#dynamic-bucket
        // When you need cross partition upsert (primary keys not contain all partition fields),
        // Dynamic Bucket mode directly maintains the mapping of keys to partition and bucket, uses
        // local disks, and initializes indexes by reading all existing keys in the table when
        // starting job. For tables with a large amount of data, there will be a significant loss in
        // performance. Moreover, initialization takes a long time. This mode is not supported at
        // this time.
        if (BucketMode.CROSS_PARTITION == bucketMode) {
            throw new UnsupportedOperationException(
                    "Cross Partitions Upsert Dynamic Bucket Mode is not supported.");
        }
        this.dynamicBucket = BucketMode.HASH_DYNAMIC == bucketMode;
        int bucket = paimonTable.coreOptions().bucket();
        if (bucket == -1 && BucketMode.BUCKET_UNAWARE == bucketMode) {
            log.warn("Append only table currently do not support dynamic bucket");
        }
        if (dynamicBucket) {
            paimonBucketAssignerFactory.init(paimonTablePath, paimonFileStoretable, parallelism);
        }
        PaimonSecurityContext.shouldEnableKerberos(paimonHadoopConfiguration);
    }

    public PaimonSinkWriter(
            Context context,
            ReadonlyConfig readonlyConfig,
            CatalogTable catalogTable,
            Table paimonFileStoretable,
            String commitUser,
            List<PaimonSinkState> states,
            JobContext jobContext,
            PaimonSinkConfig paimonSinkConfig,
            PaimonHadoopConfiguration paimonHadoopConfiguration,
            PaimonBucketAssignerFactory paimonBucketAssignerFactory) {
        this(
                context,
                readonlyConfig,
                catalogTable,
                paimonFileStoretable,
                commitUser,
                jobContext,
                paimonSinkConfig,
                paimonHadoopConfiguration,
                paimonBucketAssignerFactory);
        if (Objects.isNull(states) || states.isEmpty()) {
            return;
        }
        states.forEach(state -> commitMetrics.restoredBoundary(state.getCheckpointId()));
        try (TableCommitImpl tableCommit = paimonTable.newCommit(states.get(0).getCommitUser())) {
            Map<Long, List<CommitMessage>> commitMessagesMap =
                    states.stream()
                            .collect(
                                    Collectors.toMap(
                                            PaimonSinkState::getCheckpointId,
                                            PaimonSinkState::getCommitTables,
                                            (left, right) -> {
                                                List<CommitMessage> merged = new ArrayList<>(left);
                                                merged.addAll(right);
                                                return merged;
                                            }));
            // batch mode without checkpoint has no state to commit
            if (commitMessagesMap.isEmpty()) {
                return;
            }
            // streaming mode or batch mode with checkpoint need to recommit by stream api
            log.info("Trying to recommit states {}", commitMessagesMap);
            tableCommit.filterAndCommit(commitMessagesMap);
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED, e);
        }
    }

    @Override
    public List<TableMetrics> tableMetrics() {
        return java.util.Collections.singletonList(tableMetrics);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (TableMetrics.isControl(element)) {
            return;
        }
        awaitRecoveredGlobalCommit();
        Long payloadBytes = TableMetrics.payloadBytes(element);
        InternalRow rowData =
                writeRouting == null
                        ? RowConverter.reconvert(element, seaTunnelRowType, sinkPaimonTableSchema)
                        : writeRouting.convertForWriter(element, parallelism, taskIndex);
        try {
            PaimonSecurityContext.runSecured(
                    () -> {
                        if (dynamicBucket) {
                            // The result of calculating the remainder of the parallelism using the
                            // hash code of the primary key must be consistent with the task
                            // sequence number.
                            PaimonBucketAssigner bucketAssigner =
                                    paimonBucketAssignerFactory.getBucketAssigner(
                                            paimonTablePath,
                                            rowAssignerChannelComputer.channel(rowData));
                            // When multiple threads call assigner.assign() simultaneously, they can
                            // corrupt the internal hash map structure, leading to the
                            // ArrayIndexOutOfBoundsException during rehashing operations
                            synchronized (bucketAssigner) {
                                tableWrite.write(rowData, bucketAssigner.assign(rowData));
                                bucketAssigners.add(bucketAssigner);
                            }
                        } else {
                            tableWrite.write(rowData);
                        }
                        tableMetrics.record(metricsTable, payloadBytes);
                        return null;
                    });
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_RECORD_FAILED,
                    "This record " + element + " failed to be written",
                    e);
        }
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        if (writeRouting != null) {
            throw new UnsupportedOperationException(
                    "Online schema evolution is not supported with Paimon bucket routing");
        }
        this.sourceTableSchema =
                new AlterPaimonTableSchemaEventHandler(
                                sourceTableSchema,
                                paimonCatalog,
                                sinkPaimonTableSchema,
                                paimonTablePath)
                        .apply(event);
        reOpenTableWrite();
    }

    private void reOpenTableWrite() {
        this.seaTunnelRowType = this.sourceTableSchema.toPhysicalRowDataType();
        this.paimonTable = (FileStoreTable) paimonCatalog.getPaimonTable(paimonTablePath);
        String branchName = paimonSinkConfig.getBranch();
        if (StringUtils.isNotEmpty(branchName)) {
            BranchManager branchManager = paimonTable.branchManager();
            if (!branchManager.branchExists(branchName)) {
                throw new PaimonConnectorException(
                        PaimonConnectorErrorCode.BRANCH_NOT_EXISTS, branchName);
            }
            if (!branchManager.DEFAULT_MAIN_BRANCH.equalsIgnoreCase(branchName)) {
                this.paimonTable = this.paimonTable.switchToBranch(branchName);
                log.info("Re-switched to branch {} after reopening table", branchName);
            }
        }
        this.sinkPaimonTableSchema = this.paimonTable.schema();
        this.newTableWrite();
    }

    private void newTableWrite() {
        TableWrite oldTableWrite = this.tableWrite;
        tableWriteClose(oldTableWrite);
        this.tableWrite = this.paimonTable.newWrite(commitUser).withIOManager(ioManager);
    }

    @Override
    public Optional<PaimonCommitInfo> prepareCommit() throws IOException {
        return Optional.empty();
    }

    @Override
    public Optional<PaimonCommitInfo> prepareCommit(long checkpointId) throws IOException {
        awaitRecoveredGlobalCommit();
        try {
            List<CommitMessage> fileCommittables =
                    ((StreamTableWrite) tableWrite).prepareCommit(waitCompaction(), checkpointId);
            committables.addAll(fileCommittables);
            if (!bucketAssigners.isEmpty()) {
                List<PaimonBucketAssigner> assigners = new ArrayList<>(bucketAssigners);
                bucketAssigners.clear();
                assigners.forEach(assigner -> assigner.prepareCommit(checkpointId));
            }
            try {
                commitMetrics.prepared(checkpointId);
            } catch (RuntimeException unavailableMetric) {
                tableMetrics.commitUnavailable(metricsTable);
            }
            return Optional.of(new PaimonCommitInfo(fileCommittables, checkpointId, commitUser));
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_PRE_COMMIT_FAILED,
                    "Paimon pre-commit failed.",
                    e);
        }
    }

    @Override
    public List<PaimonSinkState> snapshotState(long checkpointId) throws IOException {
        awaitRecoveredGlobalCommit();
        PaimonSinkState paimonSinkState =
                new PaimonSinkState(new ArrayList<>(committables), commitUser, checkpointId);
        if (writeRouting != null) {
            paimonSinkState.setBucketRoutingVersion(2);
            paimonSinkState.setWriterParallelism(parallelism);
            paimonSinkState.setWriterIndex(taskIndex);
        }
        committables.clear();
        return Collections.singletonList(paimonSinkState);
    }

    @Override
    public void abortPrepare() {}

    @Override
    public void close() throws IOException {
        commitMetrics.close();
        try {
            tableWriteClose(this.tableWrite);
        } finally {
            committables.clear();
            paimonBucketAssignerFactory.clear(paimonTablePath, taskIndex);
            if (Objects.nonNull(paimonCatalog)) {
                paimonCatalog.close();
            }
            try {
                ioManager.close();
            } catch (Exception e) {
                log.warn("Failed to close io manager in paimon sink writer.", e);
            }
        }
    }

    private void tableWriteClose(TableWrite tableWrite) {
        if (Objects.nonNull(tableWrite)) {
            try {
                tableWrite.close();
            } catch (Exception e) {
                log.error("Failed to close table writer in paimon sink writer.", e);
                throw new SeaTunnelException(e);
            }
        }
    }

    @VisibleForTesting
    public boolean waitCompaction() {
        if (JobMode.BATCH.equals(jobContext.getJobMode())) {
            return true;
        }
        CoreOptions coreOptions = this.paimonTable.coreOptions();
        if (coreOptions.writeOnly()) {
            return false;
        }
        CoreOptions.ChangelogProducer changelogProducer = coreOptions.changelogProducer();
        return changelogProducer == CoreOptions.ChangelogProducer.LOOKUP
                || changelogProducer == CoreOptions.ChangelogProducer.FULL_COMPACTION;
    }
}
