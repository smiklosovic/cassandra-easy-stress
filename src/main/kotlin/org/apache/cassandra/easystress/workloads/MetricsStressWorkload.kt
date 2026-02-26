/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.easystress.workloads

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.PreparedStatement
import org.apache.cassandra.easystress.PartitionKey
import org.apache.cassandra.easystress.StressContext
import org.apache.cassandra.easystress.WorkloadParameter
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

class MetricsStressWorkload : IStressWorkload {
    @WorkloadParameter("Table variant: raw_5m, rollup_300, rollup_3600, rollup_86400")
    var table = "raw_5m"

    @WorkloadParameter("Number of distinct properties per partition")
    var properties = 1750 // average of 1000 - 2500 from schema documentation

    @WorkloadParameter("Percentage of rows that are state-based metrics (0-100)")
    var statePercent = 5

    @WorkloadParameter("Number of distinct object UUIDs (monitored nodes/clusters)")
    var objects = 1_000

    private val objectPool: List<String> by lazy {
        val rng = java.util.Random(42) // fixed seed for reproducibility across runs
        List(objects) { UUID(rng.nextLong(), rng.nextLong()).toString() }
    }

    lateinit var insertNumeric: PreparedStatement
    lateinit var insertState: PreparedStatement
    lateinit var select: PreparedStatement
    lateinit var delete: PreparedStatement

    private data class TableConfig(
        val name: String,
        val bucketSeconds: Long,
        val ttlSeconds: Int,
        val retentionSeconds: Long,
    ) {
        val numBuckets: Int get() = (retentionSeconds / bucketSeconds).toInt()
    }

    private val configs = mapOf(
        "raw_5m" to TableConfig("events_raw_5m", 300, 1_209_600, 1_209_600L),          // 14d, 4032 buckets
        "rollup_300" to TableConfig("events_rollup_300", 3600, 7_776_000, 7_776_000L),  // 90d, 2160 buckets
        "rollup_3600" to TableConfig("events_rollup_3600", 86400, 94_608_000, 94_608_000L), // ~3y, 1095 buckets
        "rollup_86400" to TableConfig("events_rollup_86400", 1_209_600, 0, 315_360_000L),   // no TTL, use 10y = ~261 buckets
    )

    private val config: TableConfig
        get() = configs[table] ?: error("Unknown table variant: $table. Valid: ${configs.keys}")

    companion object {
        private val perTableMetricSuffixes = listOf(
            "ReadLatency/count_per_second",
            "ReadLatency/99thPercentile",
            "ReadLatency/999thPercentile",
            "WriteLatency/count_per_second",
            "WriteLatency/99thPercentile",
            "WriteLatency/999thPercentile",
            "LiveSSTableCount/value",
            "PendingCompactions/value",
            "MemtableLiveDataSize/value",
            "MemtableOnHeapDataSize/value",
            "MemtableOffHeapDataSize/value",
            "LiveDiskSpaceUsed/value",
            "TotalDiskSpaceUsed/value",
            "CompressionRatio/value",
            "EstimatedPartitionCount/value",
            "MaxPartitionSize/value",
            "MeanPartitionSize/value",
            "MinPartitionSize/value",
            "BytesFlushed/count",
            "PendingFlushes/count",
            "CompactionBytesWritten/count",
            "MemtableSwitchCount/count",
            "TombstoneScannedHistogram/count",
            "LiveScannedHistogram/count",
            "SSTablesPerReadHistogram/count",
        )

        // System keyspace.table pairs — present on every Cassandra node (core properties).
        private val systemKeyspaceTables = listOf(
            "system" to "local",
            "system" to "peers_v2",
            "system" to "peer_events_v2",
            "system" to "compaction_history",
            "system" to "sstable_activity",
            "system" to "size_estimates",
            "system" to "table_estimates",
            "system" to "batches",
            "system" to "paxos",
            "system" to "built_views",
            "system_schema" to "keyspaces",
            "system_schema" to "tables",
            "system_schema" to "columns",
            "system_schema" to "types",
            "system_schema" to "indexes",
            "system_auth" to "roles",
            "system_auth" to "role_members",
            "system_auth" to "role_permissions",
            "system_distributed" to "repair_history",
            "system_traces" to "sessions",
        )

        // User keyspace.table pairs — the cardinality explosion that inflates global
        // distinct property count to ~50K. Different nodes host different user tables,
        // which is why only a subset is assigned per object.
        // 80 keyspaces × 25 tables = 2000 pairs × 25 suffixes = 50,000 per-table properties.
        private val userKeyspaceTables: List<Pair<String, String>> = buildList {
            val keyspaces = listOf(
                "analytics", "billing", "catalog", "chat", "config",
                "customers", "devices", "events", "feeds", "geo",
                "identity", "inbox", "inventory", "iot", "jobs",
                "ledger", "logging", "media", "metrics", "notifications",
                "offers", "orders", "payments", "profiles", "queue",
                "ratings", "recommendations", "reports", "rules", "search",
                "sessions", "settings", "shipments", "signals", "social",
                "store", "subscriptions", "tags", "tasks", "telemetry",
                "tenants", "tickets", "timelines", "tokens", "tracking",
                "traffic", "transactions", "usage", "users", "wallets",
                "warehouse", "webhooks", "workflows", "zones", "audit",
                "cache_ks", "comments", "content", "coupons", "crm",
                "dashboard", "emails", "experiments", "features", "forecasts",
                "gateway", "graphs", "health", "history", "images",
                "imports", "integrations", "invoices", "keywords", "launches",
            )
            val tables = listOf(
                "events", "records", "metadata", "summary", "raw",
                "by_id", "by_time", "by_user", "by_status", "by_date",
                "counters", "snapshots", "aggregates", "lookups", "index_data",
                "latest", "archive", "staging", "daily", "hourly",
                "config", "audit_log", "changes", "cache", "tombstones",
            )
            for (ks in keyspaces) {
                for (tbl in tables) {
                    add(ks to tbl)
                }
            }
        }

        // Core properties shared by ALL objects (~630 entries: OS + JVM + global Cassandra + system per-table).
        val coreProperties: List<String> = buildList {
            // OS / system-level
            addAll(
                listOf(
                    "CPU_Percentage", "/proc/loadavg/1min", "/proc/loadavg/5min", "/proc/loadavg/15min",
                    "disk_used_pct", "mem_used_pct", "net_rx_bytes", "net_tx_bytes",
                    "swap_used_pct", "open_file_desc", "thread_count", "uptime_seconds",
                    "iowait_pct", "disk_iops_read", "disk_iops_write", "disk_latency_read",
                    "disk_latency_write", "cpu_steal_pct", "cpu_system_pct", "cpu_user_pct",
                    "r::roleIsMaster",
                ),
            )
            // JVM
            addAll(
                listOf(
                    "/cassandra/jvm/memory/heapMemoryUsage/used",
                    "/cassandra/jvm/memory/heapMemoryUsage/max",
                    "/cassandra/jvm/memory/heapMemoryUsage/committed",
                    "/cassandra/jvm/memory/heapMemoryUsage/init",
                    "/cassandra/jvm/memory/nonHeapMemoryUsage/used",
                    "/cassandra/jvm/memory/nonHeapMemoryUsage/max",
                    "/cassandra/jvm/memory/nonHeapMemoryUsage/committed",
                    "/cassandra/jvm/gc/ParNew/CollectionCount",
                    "/cassandra/jvm/gc/ParNew/CollectionTime",
                    "/cassandra/jvm/gc/ConcurrentMarkSweep/CollectionCount",
                    "/cassandra/jvm/gc/ConcurrentMarkSweep/CollectionTime",
                    "/cassandra/jvm/gc/G1YoungGeneration/CollectionCount",
                    "/cassandra/jvm/gc/G1YoungGeneration/CollectionTime",
                    "/cassandra/jvm/gc/G1OldGeneration/CollectionCount",
                    "/cassandra/jvm/gc/G1OldGeneration/CollectionTime",
                    "/cassandra/jvm/threading/ThreadCount",
                    "/cassandra/jvm/threading/DaemonThreadCount",
                    "/cassandra/jvm/threading/PeakThreadCount",
                ),
            )
            // Global Cassandra metrics
            addAll(
                listOf(
                    "/cassandra/metrics/type=Storage/name=Load",
                    "/cassandra/metrics/type=Storage/name=UncompressedLoad",
                    "/cassandra/metrics/type=Storage/name=Exceptions",
                    "/cassandra/metrics/type=Storage/name=TotalHints",
                    "/cassandra/metrics/type=Storage/name=TotalHintsInProgress",
                    "/cassandra/metrics/type=Storage/name=RepairExceptions",
                    "/cassandra/metrics/type=Compaction/name=PendingTasks",
                    "/cassandra/metrics/type=Compaction/name=CompletedTasks",
                    "/cassandra/metrics/type=Compaction/name=BytesCompacted",
                    "/cassandra/metrics/type=Compaction/name=TotalCompactionsCompleted",
                    "/cassandra/metrics/type=Compaction/name=CompactionsAborted",
                    "/cassandra/metrics/type=CommitLog/name=TotalCommitLogSize",
                    "/cassandra/metrics/type=CommitLog/name=PendingTasks",
                    "/cassandra/metrics/type=CommitLog/name=CompletedTasks",
                    "/cassandra/metrics/type=CommitLog/name=WaitingOnSegmentAllocation",
                    "/cassandra/metrics/type=CommitLog/name=WaitingOnCommit",
                    "/cassandra/metrics/type=CommitLog/name=OverSizedMutations",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=Hits",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=Misses",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=HitRate",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=Size",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=Capacity",
                    "/cassandra/metrics/type=Cache/scope=KeyCache/name=Entries",
                    "/cassandra/metrics/type=Cache/scope=ChunkCache/name=Hits",
                    "/cassandra/metrics/type=Cache/scope=ChunkCache/name=Misses",
                    "/cassandra/metrics/type=Cache/scope=ChunkCache/name=HitRate",
                    "/cassandra/metrics/type=Cache/scope=ChunkCache/name=Size",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/count",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/mean",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/50thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/95thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/99thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Latency/999thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=TotalLatency/count_per_second",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Timeouts",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Unavailables",
                    "/cassandra/metrics/type=ClientRequest/scope=Read/name=Failures",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/count",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/mean",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/50thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/95thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/99thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Latency/999thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=TotalLatency/count_per_second",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Timeouts",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Unavailables",
                    "/cassandra/metrics/type=ClientRequest/scope=Write/name=Failures",
                    "/cassandra/metrics/type=ClientRequest/scope=RangeSlice/name=Latency/count",
                    "/cassandra/metrics/type=ClientRequest/scope=RangeSlice/name=Latency/99thPercentile",
                    "/cassandra/metrics/type=ClientRequest/scope=RangeSlice/name=Timeouts",
                    "/cassandra/metrics/type=ClientRequest/scope=RangeSlice/name=Unavailables",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=ReadStage/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=ReadStage/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=ReadStage/name=CompletedTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=MutationStage/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=MutationStage/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=request/scope=MutationStage/name=CompletedTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=CompactionExecutor/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=CompactionExecutor/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=CompactionExecutor/name=CompletedTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=MemtableFlushWriter/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=MemtableFlushWriter/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=GossipStage/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=GossipStage/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=AntiEntropyStage/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=HintsDispatcher/name=PendingTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=Native-Transport-Requests/name=ActiveTasks/value",
                    "/cassandra/metrics/type=ThreadPools/path=internal/scope=Native-Transport-Requests/name=PendingTasks/value",
                    "/cassandra/metrics/type=DroppedMessage/scope=READ_REQ/name=Dropped",
                    "/cassandra/metrics/type=DroppedMessage/scope=MUTATION_REQ/name=Dropped",
                    "/cassandra/metrics/type=DroppedMessage/scope=RANGE_REQ/name=Dropped",
                    "/cassandra/metrics/type=DroppedMessage/scope=HINT_REQ/name=Dropped",
                    "/cassandra/metrics/type=DroppedMessage/scope=READ_REPAIR_REQ/name=Dropped",
                    "/cassandra/metrics/type=Client/name=ConnectedNativeClients",
                    "/cassandra/metrics/type=Client/name=AuthSuccess",
                    "/cassandra/metrics/type=Client/name=AuthFailure",
                    "/cassandra/metrics/type=CQL/name=PreparedStatementsExecuted",
                    "/cassandra/metrics/type=CQL/name=RegularStatementsExecuted",
                    "/cassandra/metrics/type=CQL/name=PreparedStatementsCount",
                    "/cassandra/metrics/type=Batch/name=PartitionsPerLoggedBatch",
                    "/cassandra/metrics/type=Batch/name=PartitionsPerUnloggedBatch",
                    "/cassandra/metrics/type=Streaming/name=TotalIncomingBytes",
                    "/cassandra/metrics/type=Streaming/name=TotalOutgoingBytes",
                    "/cassandra/metrics/type=BufferPool/name=Size",
                    "/cassandra/metrics/type=BufferPool/name=UsedSize",
                    "/cassandra/metrics/type=Messaging/name=CrossNodeLatency",
                    "/cassandra/metrics/type=HintsService/name=HintsSucceeded",
                    "/cassandra/metrics/type=HintsService/name=HintsFailed",
                    "/cassandra/metrics/type=HintsService/name=HintsTimedOut",
                    "/cassandra/metrics/type=ReadRepair/name=RepairedBlocking",
                    "/cassandra/metrics/type=ReadRepair/name=Attempted",
                ),
            )
            // System per-table metrics (present on every node)
            for ((ks, tbl) in systemKeyspaceTables) {
                for (suffix in perTableMetricSuffixes) {
                    add("/cassandra/metrics/type=Table/keyspace=$ks/scope=$tbl/name=$suffix")
                }
            }
            // State-based properties
            addAll(
                listOf(
                    "schema", "cassandra_schema", "systemd_service_state",
                    "kafka_topic_list", "cluster_endpoints", "elasticsearch_indices",
                    "redis_cluster_info", "postgresql_replication_state", "opensearch_cluster_health",
                ),
            )
        }

        // User per-table metrics pool (~50K entries). Each object gets a deterministic
        // subset of these based on its index, modelling the fact that different nodes
        // host different user keyspaces/tables.
        val userPerTableProperties: List<String> = buildList {
            for ((ks, tbl) in userKeyspaceTables) {
                for (suffix in perTableMetricSuffixes) {
                    add("/cassandra/metrics/type=Table/keyspace=$ks/scope=$tbl/name=$suffix")
                }
            }
        }

        // Number of user per-table properties each object gets on top of core.
        // With properties=500 default and ~630 core entries, this controls
        // how many node-specific per-table metrics each object reports.
        private const val USER_PROPERTIES_PER_OBJECT = 375
    }

    /**
     * Returns the deterministic property list for a given object index.
     * Every object gets all [coreProperties] plus a consistent slice of
     * [userPerTableProperties] seeded by [objectIndex], capped at [properties].
     */
    private fun propertiesForObject(objectIndex: Int): List<String> {
        val offset = (objectIndex.toLong() * USER_PROPERTIES_PER_OBJECT % userPerTableProperties.size).toInt()
        val userSlice = buildList(USER_PROPERTIES_PER_OBJECT) {
            for (i in 0 until USER_PROPERTIES_PER_OBJECT) {
                add(userPerTableProperties[(offset + i) % userPerTableProperties.size])
            }
        }
        return (coreProperties + userSlice).take(properties)
    }

    private val stateValues = listOf(
        "active",
        "inactive",
        "notloaded",
        "running",
        "stopped",
        "degraded",
        "[topic1, topic2, topic3]",
        """{"status": "healthy", "version": "4.1.3"}""",
    )

    override fun schema(): List<String> {
        val c = config
        val ttlClause = if (c.ttlSeconds > 0) "AND default_time_to_live = ${c.ttlSeconds}" else ""
        return listOf(
            """
            CREATE TABLE IF NOT EXISTS ${c.name} (
                object      text,
                bucket_time timestamp,
                property    text,
                time        timestamp,
                avg         double,
                max         double,
                min         double,
                state       text,
                PRIMARY KEY ((object, bucket_time), property, time)
            ) WITH CLUSTERING ORDER BY (property DESC, time DESC)
            AND compaction = {
                'class': 'org.apache.cassandra.db.compaction.UnifiedCompactionStrategy',
                'scaling_parameters': 'T4'
            }
            AND compression = {
                'class': 'org.apache.cassandra.io.compress.LZ4Compressor',
                'chunk_length_in_kb': '16'
            }
            AND bloom_filter_fp_chance = 0.01
            AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
            AND speculative_retry = '99.0PERCENTILE'
            AND memtable_flush_period_in_ms = 0
            """.trimIndent(),
        )
    }

    override fun prepare(session: CqlSession) {
        val t = config.name
        insertNumeric = session.prepare(
            "INSERT INTO $t (object, bucket_time, property, time, avg, max, min) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        insertState = session.prepare(
            "INSERT INTO $t (object, bucket_time, property, time, state) VALUES (?, ?, ?, ?, ?)",
        )
        select = session.prepare(
            "SELECT property, time, avg, max, min, state FROM $t WHERE object = ? AND bucket_time = ?",
        )
        delete = session.prepare(
            "DELETE FROM $t WHERE object = ? AND bucket_time = ?",
        )
    }

    override fun getDefaultReadRate(): Double = 0.00

    override fun getRunner(context: StressContext): IStressRunner {
        val c = config
        val numBuckets = c.numBuckets
        val objectCount = objectPool.size

        // Anchor all bucket computations to a fixed point so every object
        // shares the same set of bucket boundaries regardless of wall-clock drift.
        val anchorEpoch = Instant.now().epochSecond
        val anchorBucket = anchorEpoch - (anchorEpoch % c.bucketSeconds)

        return object : IStressRunner {
            private fun randomBucketTime(random: ThreadLocalRandom): Instant {
                val bucketIndex = random.nextInt(numBuckets)
                return Instant.ofEpochSecond(anchorBucket - bucketIndex * c.bucketSeconds)
            }

            private fun randomTimeInBucket(random: ThreadLocalRandom, bucketTime: Instant): Instant {
                val offsetSeconds = random.nextLong(c.bucketSeconds)
                return bucketTime.plusSeconds(offsetSeconds)
            }

            override fun getNextMutation(partitionKey: PartitionKey): Operation {
                val random = ThreadLocalRandom.current()
                val objectIndex = random.nextInt(objectCount)
                val objectId = objectPool[objectIndex]
                val props = propertiesForObject(objectIndex)
                val bucketTime = randomBucketTime(random)
                val time = randomTimeInBucket(random, bucketTime)
                val property = props[random.nextInt(props.size)]
                val isState = random.nextInt(100) < statePercent

                val bound = if (isState) {
                    insertState
                        .bind()
                        .setString(0, objectId)
                        .setInstant(1, bucketTime)
                        .setString(2, property)
                        .setInstant(3, time)
                        .setString(4, stateValues[random.nextInt(stateValues.size)])
                } else {
                    val value = random.nextDouble(0.0, 100_000.0)
                    val variance = random.nextDouble(0.0, value * 0.1 + 1.0)
                    insertNumeric
                        .bind()
                        .setString(0, objectId)
                        .setInstant(1, bucketTime)
                        .setString(2, property)
                        .setInstant(3, time)
                        .setDouble(4, value)
                        .setDouble(5, value + variance)
                        .setDouble(6, value - variance)
                }

                return Operation.Mutation(bound)
            }

            override fun getNextSelect(partitionKey: PartitionKey): Operation {
                val random = ThreadLocalRandom.current()
                val objectIndex = random.nextInt(objectCount)
                val bucketTime = randomBucketTime(random)

                val bound = select
                    .bind()
                    .setString(0, objectPool[objectIndex])
                    .setInstant(1, bucketTime)
                return Operation.SelectStatement(bound)
            }

            override fun getNextDelete(partitionKey: PartitionKey): Operation {
                val random = ThreadLocalRandom.current()
                val objectIndex = random.nextInt(objectCount)
                val bucketTime = randomBucketTime(random)

                val bound = delete
                    .bind()
                    .setString(0, objectPool[objectIndex])
                    .setInstant(1, bucketTime)
                return Operation.Deletion(bound)
            }
        }
    }
}
