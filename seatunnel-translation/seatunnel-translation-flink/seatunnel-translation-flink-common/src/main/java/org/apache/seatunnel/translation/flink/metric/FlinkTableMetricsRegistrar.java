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

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/** Registers REST-compatible table gauges backed by the writers' current counters. */
public final class FlinkTableMetricsRegistrar {
    static final String SHARD_SEPARATOR = "__";
    private static final int MAX_NATIVE_GAUGES = 800;

    private FlinkTableMetricsRegistrar() {}

    public static void register(
            MetricsContext context, Supplier<List<TableMetrics>> metricsSupplier) {
        List<TableMetrics> initial = null;
        Map<String, TableMetrics.TableSnapshot> catalog = Collections.emptyMap();
        List<Map<String, Set<String>>> shards = Collections.emptyList();
        try {
            initial = new ArrayList<>(metricsSupplier.get());
            catalog = TableMetrics.snapshot(initial);
            shards = TableMetrics.shardCatalog(catalog);
        } catch (RuntimeException invalid) {
            // Keep the JSON status available even when the initial catalog cannot be read.
        }
        final List<TableMetrics> registered = initial;
        if (shards.isEmpty()) {
            context.gauge(TableMetrics.GAUGE, () -> json(metricsSupplier, registered, null));
        } else {
            for (int index = 0; index < shards.size(); index++) {
                Map<String, Set<String>> shard = shards.get(index);
                String name =
                        shards.size() == 1
                                ? TableMetrics.GAUGE
                                : TableMetrics.GAUGE
                                        + SHARD_SEPARATOR
                                        + index
                                        + "_of_"
                                        + shards.size();
                context.gauge(name, () -> json(metricsSupplier, registered, shard));
            }
        }
        // JSON keeps full coverage without increasing the legacy native metric cardinality.
        long nativeGaugeCount =
                catalog.values().stream()
                        .mapToLong(entry -> "sink".equals(entry.getDirection()) ? 8 : 4)
                        .sum();
        if (nativeGaugeCount > MAX_NATIVE_GAUGES) {
            return;
        }
        for (TableMetrics.TableSnapshot entry : catalog.values()) {
            String direction = entry.getDirection();
            String table = entry.getTable();
            if ("source".equals(direction)) {
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SOURCE_RECEIVED_COUNT,
                        TableMetrics.TableSnapshot::getRows);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SOURCE_RECEIVED_BYTES,
                        TableMetrics.TableSnapshot::getBytes);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SOURCE_RECEIVED_QPS,
                        TableMetrics.TableSnapshot::getQps);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SOURCE_RECEIVED_BYTES_PER_SECONDS,
                        TableMetrics.TableSnapshot::getBytesPerSecond);
            } else if ("sink".equals(direction)) {
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_WRITE_COUNT,
                        TableMetrics.TableSnapshot::getRows);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_WRITE_BYTES,
                        TableMetrics.TableSnapshot::getBytes);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_WRITE_QPS,
                        TableMetrics.TableSnapshot::getQps);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_WRITE_BYTES_PER_SECONDS,
                        TableMetrics.TableSnapshot::getBytesPerSecond);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_COMMITTED_COUNT,
                        TableMetrics.TableSnapshot::getCommittedRows);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_COMMITTED_BYTES,
                        TableMetrics.TableSnapshot::getCommittedBytes);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_COMMITTED_QPS,
                        TableMetrics.TableSnapshot::getCommittedQps);
                gauge(
                        context,
                        metricsSupplier,
                        registered,
                        direction,
                        table,
                        MetricNames.SINK_COMMITTED_BYTES_PER_SECONDS,
                        TableMetrics.TableSnapshot::getCommittedBytesPerSecond);
            }
        }
    }

    private static <T> void gauge(
            MetricsContext context,
            Supplier<List<TableMetrics>> supplier,
            List<TableMetrics> initial,
            String direction,
            String table,
            String name,
            Function<TableMetrics.TableSnapshot, T> value) {
        context.gauge(
                metricName(name, table),
                () -> {
                    try {
                        List<TableMetrics> current = supplier.get();
                        if (!sameProviders(initial, current)) {
                            return null;
                        }
                        TableMetrics.TableSnapshot snapshot =
                                TableMetrics.snapshot(current, direction, table);
                        return snapshot == null ? null : value.apply(snapshot);
                    } catch (RuntimeException invalid) {
                        return null;
                    }
                });
    }

    public static String metricName(String name, String table) {
        StringBuilder metric = new StringBuilder(name.length() + table.length() + 1);
        metric.append(name).append('#');
        for (int i = 0; i < table.length(); i++) {
            char c = table.charAt(i);
            switch (c) {
                case '%':
                    metric.append("%25");
                    break;
                case '.':
                    metric.append("%2E");
                    break;
                case ' ':
                    metric.append("%20");
                    break;
                case ',':
                    metric.append("%2C");
                    break;
                case ':':
                    metric.append("%3A");
                    break;
                default:
                    metric.append(c);
            }
        }
        return metric.toString();
    }

    private static boolean sameProviders(List<TableMetrics> initial, List<TableMetrics> current) {
        if (current == null || current.size() != initial.size()) {
            return false;
        }
        for (int i = 0; i < initial.size(); i++) {
            if (initial.get(i) != current.get(i)) {
                return false;
            }
        }
        return true;
    }

    private static String json(
            Supplier<List<TableMetrics>> supplier,
            List<TableMetrics> initial,
            Map<String, Set<String>> shard) {
        try {
            List<TableMetrics> current = supplier.get();
            if (initial != null && !sameProviders(initial, current)) {
                return TableMetrics.unavailable("sink", "CATALOG_CHANGED").toJson();
            }
            return TableMetrics.toJson(current, shard);
        } catch (RuntimeException invalid) {
            return TableMetrics.unavailable("sink", "TABLE_METRICS_UNAVAILABLE").toJson();
        }
    }
}
