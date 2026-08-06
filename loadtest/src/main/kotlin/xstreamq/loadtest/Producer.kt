package xstreamq.loadtest

import redis.clients.jedis.JedisPool
import redis.clients.jedis.StreamEntryID
import redis.clients.jedis.params.XAddParams
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicLong

/**
 * The producer fleet: one virtual thread per concurrent publisher.
 *
 * The shape here is the argument for Loom. Every publisher is a plain
 * straight-line loop — claim a sequence number, sleep until it is due, do a
 * *blocking* XADD — with no callbacks, no futures, no reactive operators. Under
 * platform threads, 512 of those would mean 512 OS threads mostly parked on a
 * socket read; under virtual threads they cost a few hundred bytes each and the
 * carrier pool stays busy.
 *
 * On JDK 24+ (JEP 491) `synchronized` no longer pins a carrier thread, which
 * matters directly: Jedis and commons-pool2 both take monitors on the borrow
 * path. On JDK 21 a pool this contended would pin carriers and throttle the
 * whole fleet — the workaround being to size the pool to the carrier count and
 * give up the concurrency. Here it just works.
 *
 * Load is generated **open-loop**: message `n` is due at `start + n / rate`
 * regardless of whether the previous one has landed. A closed-loop generator
 * (send, await, send) would quietly reduce its own offered load exactly when the
 * system under test slows down — measuring a queue that is never actually
 * pushed past its limit.
 */
class Producer(
    private val config: Config,
    private val pool: JedisPool,
    private val metrics: Metrics,
) {
    private val payload = Payload(config.payloadBytes)
    private val streamKey = Keys.stream(config.stream)

    /** Publishes `config.messages` entries and returns the wall-clock duration. */
    fun run(): Duration {
        val sequence = AtomicLong(0)
        val startNanos = System.nanoTime()
        val intervalNanos = if (config.rate > 0) 1_000_000_000.0 / config.rate else 0.0

        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            val workers = List(config.concurrency) { Callable { worker(sequence, startNanos, intervalNanos) } }
            // invokeAll blocks until every worker finishes; get() then rethrows
            // anything a worker died of instead of losing it silently.
            executor.invokeAll(workers).forEach { it.get() }
        }

        return Duration.ofNanos(System.nanoTime() - startNanos)
    }

    private fun worker(sequence: AtomicLong, startNanos: Long, intervalNanos: Double) {
        // XAddParams is a mutable builder, so each worker gets its own rather than
        // sharing one across threads.
        val params =
            XAddParams.xAddParams().id(StreamEntryID.NEW_ENTRY).also {
                if (config.maxlen >= 0) it.maxLen(config.maxlen).approximateTrimming()
            }

        while (true) {
            val n = sequence.getAndIncrement()
            if (n >= config.messages) return

            val dueNanos = startNanos + (n * intervalNanos).toLong()
            if (intervalNanos > 0) parkUntil(dueNanos)
            publish(n, dueNanos, params)
        }
    }

    /**
     * Sleep until a message is due.
     *
     * Under a millisecond there is no point: the scheduler cannot honour the
     * request that precisely and the park costs more than the wait. Above it,
     * `Thread.sleep` on a virtual thread unmounts and frees the carrier — which
     * is why 512 idle-but-scheduled publishers cost essentially nothing.
     */
    private fun parkUntil(dueNanos: Long) {
        val waitNanos = dueNanos - System.nanoTime()
        if (waitNanos > 1_000_000L) Thread.sleep(Duration.ofNanos(waitNanos))
    }

    private fun publish(sequence: Long, dueNanos: Long, params: XAddParams) {
        val fields = payload.fields(sequence, System.currentTimeMillis())

        try {
            val borrowBegan = System.nanoTime()
            pool.resource.use { jedis ->
                val acquired = System.nanoTime()
                metrics.poolWait.recordValue(acquired - borrowBegan)

                jedis.xadd(streamKey, params, fields)

                val landed = System.nanoTime()
                metrics.redisRtt.recordValue(landed - acquired)
                if (config.rate > 0) metrics.service.recordValue((landed - dueNanos).coerceAtLeast(0))
            }
            metrics.sent.increment()
        } catch (cause: Exception) {
            // A publish failure is data, not a reason to stop: a run that dies on the
            // first connection blip tells you nothing about behaviour under load.
            metrics.failed.increment()
            metrics.recordError(cause)
        }
    }
}
