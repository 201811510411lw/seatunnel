/*
 *  Licensed to the Apache Software Foundation (ASF) under one or more
 *  contributor license agreements.  See the NOTICE file distributed with
 *  this work for additional information regarding copyright ownership.
 *  The ASF licenses this file to You under the Apache License, Version 2.0
 *  (the "License"); you may not use this file except in compliance with
 *  the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.apache.seatunnel.translation.flink.metric;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Gauge;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.Metric;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.apache.flink.metrics.MeterView;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class FlinkMetricContext implements MetricsContext {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Logger LOGGER = LoggerFactory.getLogger(FlinkMetricContext.class);

    private final Map<String, Metric> metrics = new ConcurrentHashMap<>();

    private final StreamingRuntimeContext runtimeContext;

    public FlinkMetricContext(StreamingRuntimeContext runtimeContext) {
        this.runtimeContext = runtimeContext;
    }

    @Override
    public Counter counter(String name) {
        if (metrics.containsKey(name)) {
            return (Counter) metrics.get(name);
        }
        return this.counter(name, new FlinkCounter(name, runtimeContext.getLongCounter(name)));
    }

    @Override
    public <C extends Counter> C counter(String name, C counter) {
        this.addMetric(name, counter);
        return counter;
    }

    @Override
    public Meter meter(String name) {
        if (metrics.containsKey(name)) {
            return (Meter) metrics.get(name);
        }
        return this.meter(
                name,
                new FlinkMeter(
                        name, runtimeContext.getMetricGroup().meter(name, new MeterView(5))));
    }

    @Override
    public <M extends Meter> M meter(String name, M meter) {
        this.addMetric(name, meter);
        return meter;
    }

    @Override
    public <T> Gauge<T> gauge(String name, Gauge<T> gauge) {
        final boolean tableMetrics =
                TableMetrics.GAUGE.equals(name)
                        || name.startsWith(
                                TableMetrics.GAUGE + FlinkTableMetricsRegistrar.SHARD_SEPARATOR);
        if (tableMetrics || "chronoforgeCdcDelay".equals(name)) {
            // REST metric caches can outlive an execution attempt. Bind the value itself to
            // the task that produced its counters, rather than trusting the endpoint alone.
            final String jobId = runtimeContext.getJobId().toHexString();
            final int subtaskIndex = runtimeContext.getIndexOfThisSubtask();
            final int attemptNumber = runtimeContext.getAttemptNumber();
            runtimeContext
                    .getMetricGroup()
                    .gauge(
                            name,
                            () -> {
                                ObjectNode payload;
                                try {
                                    String raw = String.valueOf(gauge.getValue());
                                    if (!tableMetrics && raw.length() > 4096) {
                                        throw new IllegalArgumentException(
                                                "CDC delay payload exceeds size limit");
                                    }
                                    payload = (ObjectNode) JSON.readTree(raw);
                                    if (payload == null) {
                                        throw new IllegalArgumentException(
                                                "Missing metrics object");
                                    }
                                } catch (Exception invalid) {
                                    payload = JSON.createObjectNode();
                                    payload.put("version", tableMetrics ? 2 : 1);
                                    payload.put("complete", false);
                                    if (tableMetrics) {
                                        payload.put("truncated", false);
                                        payload.put("failureReason", "SERIALIZATION_FAILED");
                                        payload.putArray("tables");
                                    } else {
                                        payload.put("failureCode", "SERIALIZATION_FAILED");
                                    }
                                }
                                payload.put("jobId", jobId);
                                payload.put("subtaskIndex", subtaskIndex);
                                payload.put("attemptNumber", attemptNumber);
                                payload.put("sampledAt", System.currentTimeMillis());
                                String value = payload.toString();
                                if (tableMetrics && !TableMetrics.fitsMetricDump(value)) {
                                    payload.put("complete", false);
                                    payload.put("truncated", true);
                                    payload.put("failureReason", "TABLE_LIMIT_EXCEEDED");
                                    payload.putArray("tables");
                                    return payload.toString();
                                }
                                return value;
                            });
        } else {
            runtimeContext.getMetricGroup().gauge(name, gauge::getValue);
        }
        return gauge;
    }

    protected void addMetric(String name, Metric metric) {
        if (metric == null) {
            LOGGER.warn("Ignoring attempted add of a metric due to being null for name {}.", name);
        } else {
            synchronized (this) {
                Metric prior = this.metrics.put(name, metric);
                if (prior != null) {
                    this.metrics.put(name, prior);
                    LOGGER.warn(
                            "Name collision: MetricsContext already contains a Metric with the name '"
                                    + name
                                    + "'. Metric will not be reported.");
                }
            }
        }
    }
}
