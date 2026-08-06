package xstreamq.loadtest

import org.apache.commons.pool2.impl.GenericObjectPoolConfig
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import java.net.URI
import java.nio.file.Files
import java.nio.file.Paths
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.system.exitProcess

fun main(args: Array<String>) {
    val config =
        try {
            Config.parse(args) ?: return
        } catch (cause: Exception) {
            System.err.println(cause.message)
            exitProcess(2)
        }

    val pool = buildPool(config)
    val metrics = Metrics()
    val observer = Observer(config, pool)

    pool.use {
        banner(config)

        try {
            pool.resource.use { jedis -> jedis.ping() }
        } catch (cause: Exception) {
            System.err.println("cannot reach Redis at ${config.redisUri}: ${cause.message}")
            System.err.println("start one with:  bun run redis:up")
            exitProcess(1)
        }

        if (config.reset) {
            observer.reset()
            println("reset: streams, groups and dedupe markers for '${config.stream}' removed\n")
        }

        val console = Console(config, metrics, observer, pool)
        console.start()

        val elapsed = Producer(config, pool, metrics).run()
        console.publishFinished(elapsed)

        val settled = console.awaitDrain()
        console.stop()

        summarise(config, metrics, observer, pool, elapsed, settled)
    }
}

private fun buildPool(config: Config): JedisPool {
    val poolConfig =
        GenericObjectPoolConfig<Jedis>().apply {
            maxTotal = config.connections
            maxIdle = config.connections
            minIdle = config.connections.coerceAtMost(8)
            // Virtual threads blocking on an exhausted pool is the intended
            // behaviour, not a failure — it is the queueing this test measures.
            blockWhenExhausted = true
            setMaxWait(Duration.ofSeconds(30))
            testOnBorrow = false
            testWhileIdle = false
        }
    return JedisPool(poolConfig, URI(config.redisUri))
}

private fun banner(config: Config) {
    val runtime = Runtime.getRuntime()
    println(
        """
        xstreamq load generator — Kotlin + virtual threads
        ─────────────────────────────────────────────────────────────
          JDK              ${System.getProperty("java.version")} (${runtime.availableProcessors()} cores)
          Redis            ${config.redisUri}
          stream / group   ${config.stream} / ${config.group}
          messages         ${config.messages.pretty()}
          target rate      ${if (config.rate > 0) "${config.rate.toLong().pretty()}/s" else "unbounded"}
          virtual threads  ${config.concurrency.toLong().pretty()} over ${config.connections} pooled sockets
          payload          ${config.payloadBytes} B
        ─────────────────────────────────────────────────────────────
        """.trimIndent(),
    )
    println()
}

/**
 * The live display, and the drain wait after publishing stops.
 *
 * Runs on a platform thread on purpose: it is one long-lived loop doing periodic
 * work, which is precisely the case virtual threads do *not* improve. Using one
 * here would be cargo cult.
 */
private class Console(
    private val config: Config,
    private val metrics: Metrics,
    private val observer: Observer,
    private val pool: JedisPool,
) {
    private val running = AtomicBoolean(true)
    private val startNanos = System.nanoTime()
    private var lastSent = 0L
    private var thread: Thread? = null

    fun start() {
        thread =
            Thread.ofPlatform().daemon().name("console").start {
                while (running.get()) {
                    Thread.sleep(Duration.ofSeconds(1))
                    if (running.get()) println(line())
                }
            }
    }

    fun stop() {
        running.set(false)
        thread?.join(Duration.ofSeconds(2).toMillis())
    }

    fun publishFinished(elapsed: Duration) {
        val sent = metrics.sent.sum()
        val rate = if (elapsed.toMillis() > 0) sent * 1000.0 / elapsed.toMillis() else 0.0
        println()
        println(
            "publish complete: ${sent.pretty()} in ${"%.1f".format(elapsed.toMillis() / 1000.0)}s " +
                "(${"%,.0f".format(rate)}/s), ${metrics.failed.sum().pretty()} failed",
        )
        println("waiting for consumers to drain…")
        println()
    }

    /**
     * Wait until every published message reaches a terminal state.
     *
     * "Terminal" means handled or dead-lettered — the harness's `resolved` count.
     * Falling back to stream depth alone would not do: an empty pending list is
     * also what a run with no consumer attached looks like.
     */
    fun awaitDrain(): Boolean {
        val deadline = System.nanoTime() + Duration.ofSeconds(config.drainTimeoutSeconds).toNanos()

        while (System.nanoTime() < deadline) {
            val progress = Progress.read(pool)
            if (progress != null && progress.resolved >= config.messages && observer.sample().settled) return true
            Thread.sleep(Duration.ofMillis(250))
        }
        return false
    }

    private fun line(): String {
        val sent = metrics.sent.sum()
        val delta = sent - lastSent
        lastSent = sent
        val seconds = (System.nanoTime() - startNanos) / 1_000_000_000
        val rtt = Percentiles.of(metrics.redisRtt.copy())
        val wait = Percentiles.of(metrics.poolWait.copy())
        val progress = Progress.read(pool)

        return "[%4ds] pub %s (%s/s)  rtt %s  wait-p99 %s  │  %s  │  %s".format(
            seconds,
            sent.pretty(),
            delta.pretty(),
            "%.2fms".format(rtt.p50),
            "%.2fms".format(wait.p99),
            observer.sample().format(),
            progress?.format() ?: "no consumer reporting",
        )
    }
}

private fun summarise(
    config: Config,
    metrics: Metrics,
    observer: Observer,
    pool: JedisPool,
    elapsed: Duration,
    settled: Boolean,
) {
    val sent = metrics.sent.sum()
    val failed = metrics.failed.sum()
    val seconds = elapsed.toMillis() / 1000.0
    val throughput = if (seconds > 0) sent / seconds else 0.0
    val rtt = Percentiles.of(metrics.redisRtt.copy())
    val wait = Percentiles.of(metrics.poolWait.copy())
    val service = Percentiles.of(metrics.service.copy())
    val depth = observer.sample()
    val progress = Progress.read(pool)

    println()
    println("═════════════════════════════════════════════════════════════")
    println("  PRODUCER (Kotlin, ${config.concurrency} virtual threads)")
    println("    published        ${sent.pretty()} in ${"%.1f".format(seconds)}s  →  ${"%,.0f".format(throughput)} msg/s")
    if (failed > 0) println("    failed           ${failed.pretty()}")
    println("    redis rtt        ${rtt.format()}")
    println("    pool wait        ${wait.format()}")
    if (config.rate > 0) println("    service time     ${service.format()}   (open-loop, vs schedule)")

    metrics.errorSummary().take(3).forEach { (message, count) -> println("    error            ${count.pretty()} × $message") }

    println()
    println("  QUEUE")
    println("    ${depth.format()}")

    if (progress != null) {
        println()
        println("  CONSUMER (TypeScript xstreamq)")
        println("    delivered        ${progress.delivered.pretty()}  (includes redeliveries)")
        println("    succeeded        ${progress.succeeded.pretty()}")
        println("    failed attempts  ${progress.failedAttempts.pretty()}")
        println("    dead-lettered    ${progress.dlq.pretty()}")
        println("    duplicates seen  ${progress.duplicates.pretty()}")
        println("    end-to-end       p50 ${"%.0f".format(progress.e2eP50Ms)}ms  p99 ${"%.0f".format(progress.e2eP99Ms)}ms")
        if (progress.kills > 0) {
            println()
            println("  CHAOS")
            println("    workers killed   ${progress.kills.pretty()}")
            println("    dlq never failed ${progress.dlqNeverFailed.pretty()}   (retry budget spent on kills, not failures)")
        }
        println()

        val accounted = progress.resolved
        if (accounted >= sent && sent > 0) {
            println("  ✓ every published message accounted for (${accounted.pretty()}/${sent.pretty()})")
        } else {
            println("  ✗ unaccounted: ${(sent - accounted).pretty()} of ${sent.pretty()} never reached a terminal state")
        }
        if (!settled) println("  ! drain timed out after ${config.drainTimeoutSeconds}s — numbers above are a snapshot, not a final state")
    } else {
        println()
        println("  ! no consumer reported in. Start the harness with:  bun run loadtest/harness/supervisor.ts")
    }
    println("═════════════════════════════════════════════════════════════")

    writeReport(config, sent, failed, seconds, throughput, rtt, wait, service, depth, progress, settled)
}

private fun writeReport(
    config: Config,
    sent: Long,
    failed: Long,
    seconds: Double,
    throughput: Double,
    rtt: Percentiles,
    wait: Percentiles,
    service: Percentiles,
    depth: Observer.Depth,
    progress: Progress?,
    settled: Boolean,
) {
    val path = Paths.get(config.report)
    path.parent?.let { Files.createDirectories(it) }

    val json =
        """
        {
          "config": {
            "messages": ${config.messages}, "rate": ${config.rate},
            "concurrency": ${config.concurrency}, "connections": ${config.connections},
            "payloadBytes": ${config.payloadBytes}
          },
          "producer": {
            "sent": $sent, "failed": $failed,
            "seconds": ${"%.3f".format(seconds)}, "throughputPerSecond": ${"%.1f".format(throughput)},
            "redisRttMs": { "p50": ${"%.3f".format(rtt.p50)}, "p99": ${"%.3f".format(rtt.p99)}, "max": ${"%.3f".format(rtt.max)} },
            "poolWaitMs": { "p50": ${"%.3f".format(wait.p50)}, "p99": ${"%.3f".format(wait.p99)}, "max": ${"%.3f".format(wait.max)} },
            "serviceMs": { "p50": ${"%.3f".format(service.p50)}, "p99": ${"%.3f".format(service.p99)}, "max": ${"%.3f".format(service.max)} }
          },
          "queue": {
            "mainLength": ${depth.mainLength}, "pending": ${depth.pending},
            "retryLength": ${depth.retryLength}, "retryPending": ${depth.retryPending},
            "dlqLength": ${depth.dlqLength}
          },
          "consumer": ${
            progress?.let {
                """{ "delivered": ${it.delivered}, "succeeded": ${it.succeeded}, "failedAttempts": ${it.failedAttempts},
            "dlq": ${it.dlq}, "duplicates": ${it.duplicates}, "resolved": ${it.resolved},
            "e2eP50Ms": ${it.e2eP50Ms}, "e2eP99Ms": ${it.e2eP99Ms} }"""
            } ?: "null"
        },
          "drained": $settled
        }
        """.trimIndent()

    Files.writeString(path, json + "\n")
    println("report written to ${path.toAbsolutePath()}")
}
