package xstreamq.loadtest

import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool

/**
 * Reads the queue's depth the same way `xstreamq depth` does, but from outside
 * the library — straight off the key layout in [Keys].
 *
 * Every lookup tolerates a missing key or group. Early in a run the consumer may
 * not have created its group yet, and the retry stream and DLQ do not exist at
 * all until something has actually failed; none of that is an error worth
 * stopping a load test for.
 */
class Observer(private val config: Config, private val pool: JedisPool) {
    private val main = Keys.stream(config.stream)
    private val retry = Keys.retry(config.stream, config.group)
    private val dlq = Keys.dlq(config.stream, config.group)
    private val retryGroup = Keys.retryGroup(config.group)

    /**
     * One sample of where every message currently is.
     *
     * `mainLength` is the stream's *log* length, not a backlog — entries stay
     * after they are acked until something trims them. `pending` is the real
     * in-flight count.
     */
    data class Depth(
        val mainLength: Long,
        val pending: Long,
        val retryLength: Long,
        val retryPending: Long,
        val dlqLength: Long,
    ) {
        /** Nothing in flight anywhere: the consumers have caught up. */
        val settled: Boolean get() = pending == 0L && retryPending == 0L

        fun format(): String = "main $mainLength (pel $pending)  retry $retryLength (pel $retryPending)  dlq $dlqLength"
    }

    fun sample(): Depth =
        pool.resource.use { jedis ->
            Depth(
                mainLength = length(jedis, main),
                pending = pending(jedis, main, config.group),
                retryLength = length(jedis, retry),
                retryPending = pending(jedis, retry, retryGroup),
                dlqLength = length(jedis, dlq),
            )
        }

    /** Remove everything this run touches, so a rerun starts from a known state. */
    fun reset() {
        pool.resource.use { jedis ->
            jedis.del(main, retry, dlq)
            jedis.srem(Keys.REGISTRY, """{"stream":"${config.stream}","group":"${config.group}"}""")
            // Dedupe markers are per-message keys, so they need a scan rather than a del.
            val prefix = "${Keys.stream(config.stream)}.${config.group}.dedupe.*"
            val found = jedis.keys(prefix)
            if (found.isNotEmpty()) jedis.del(*found.toTypedArray())
        }
    }

    private fun length(jedis: Jedis, key: String): Long =
        try {
            jedis.xlen(key)
        } catch (_: Exception) {
            0L
        }

    private fun pending(jedis: Jedis, key: String, group: String): Long =
        try {
            jedis.xpending(key, group)?.total ?: 0L
        } catch (_: Exception) {
            // No such key, or no such group yet.
            0L
        }
}
