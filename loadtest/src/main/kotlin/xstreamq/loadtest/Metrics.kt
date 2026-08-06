package xstreamq.loadtest

import org.HdrHistogram.ConcurrentHistogram
import org.HdrHistogram.Histogram
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder

/**
 * Producer-side measurements.
 *
 * Three histograms, deliberately kept apart, because collapsing them into one
 * "publish latency" number is how a load test lies to you:
 *
 *   poolWait   time blocked waiting for a pooled socket. With 512 virtual
 *              threads against 64 connections this is *supposed* to dominate —
 *              it is queueing for the scarce resource, not Redis being slow.
 *   redisRtt   the XADD round trip once a connection is in hand. This is the
 *              only number that says anything about Redis itself.
 *   service    from the moment a message was *due* (per the target rate) to the
 *              moment it landed. Measured against the schedule rather than
 *              against the send, so falling behind shows up here instead of
 *              being hidden — the coordinated-omission correction.
 *
 * `service` is only meaningful in paced mode; unbounded mode has no schedule to
 * fall behind, so Main leaves it out of the report.
 *
 * All three auto-resize, so a pathological outlier widens the histogram instead
 * of throwing out of the hot path.
 */
class Metrics {
    val poolWait: ConcurrentHistogram = ConcurrentHistogram(3).also { it.isAutoResize = true }
    val redisRtt: ConcurrentHistogram = ConcurrentHistogram(3).also { it.isAutoResize = true }
    val service: ConcurrentHistogram = ConcurrentHistogram(3).also { it.isAutoResize = true }

    val sent: LongAdder = LongAdder()
    val failed: LongAdder = LongAdder()

    private val errors = ConcurrentHashMap<String, LongAdder>()

    fun recordError(cause: Throwable) {
        val key = "${cause::class.simpleName}: ${cause.message}"
        errors.computeIfAbsent(key) { LongAdder() }.increment()
    }

    /** The distinct failure modes seen, commonest first. Empty on a clean run. */
    fun errorSummary(): List<Pair<String, Long>> =
        errors.entries.map { it.key to it.value.sum() }.sortedByDescending { it.second }
}

/** Percentiles of a nanosecond histogram, in milliseconds. */
data class Percentiles(val count: Long, val p50: Double, val p90: Double, val p99: Double, val max: Double) {
    fun format(): String = "p50 ${fmt(p50)}  p90 ${fmt(p90)}  p99 ${fmt(p99)}  max ${fmt(max)}"

    private fun fmt(ms: Double): String = if (ms < 10) "%.2fms".format(ms) else "%.0fms".format(ms)

    companion object {
        private const val NANOS_PER_MILLI = 1_000_000.0

        fun of(histogram: Histogram): Percentiles =
            Percentiles(
                count = histogram.totalCount,
                p50 = histogram.getValueAtPercentile(50.0) / NANOS_PER_MILLI,
                p90 = histogram.getValueAtPercentile(90.0) / NANOS_PER_MILLI,
                p99 = histogram.getValueAtPercentile(99.0) / NANOS_PER_MILLI,
                max = histogram.maxValue / NANOS_PER_MILLI,
            )
    }
}
