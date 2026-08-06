package xstreamq.loadtest

import redis.clients.jedis.JedisPool

/**
 * The consumer harness's side of the story, read out of a single Redis key.
 *
 * The producer can see depth (what is in the streams) but not outcome — whether
 * a message was handled, retried, deduplicated, or dead-lettered is knowledge
 * only the handler has. Rather than instrument every message with an extra
 * round trip, the TypeScript harness overwrites one key roughly once a second
 * and the producer reads it. One write per second is free; per-message
 * bookkeeping in Redis would distort the very throughput being measured.
 *
 * The parse is deliberately forgiving. A missing, half-written, or absent key
 * just means "no consumer reporting yet", which is a normal state for the first
 * second of a run and for any run with no consumer attached at all.
 */
data class Progress(
    val delivered: Long = 0,
    val succeeded: Long = 0,
    val failedAttempts: Long = 0,
    val dlq: Long = 0,
    val duplicates: Long = 0,
    /** Distinct sequence numbers that reached a terminal state: handled or dead-lettered. */
    val resolved: Long = 0,
    val e2eP50Ms: Double = 0.0,
    val e2eP99Ms: Double = 0.0,
    /** Workers SIGKILLed so far. 0 unless the harness is running chaos mode. */
    val kills: Long = 0,
    /** Dead-lettered without the handler ever failing — retry budget spent on kills alone. */
    val dlqNeverFailed: Long = 0,
) {
    fun format(): String =
        "handled ${succeeded.pretty()}  dlq ${dlq.pretty()}  dup ${duplicates.pretty()}" +
            if (kills > 0) "  kills $kills" else ""

    companion object {
        const val KEY = "xstreamq:loadtest:progress"

        fun read(pool: JedisPool): Progress? =
            try {
                pool.resource.use { jedis -> jedis.get(KEY)?.let(::parse) }
            } catch (_: Exception) {
                null
            }

        /**
         * Pull numbers out of the harness's flat JSON object.
         *
         * A regex rather than a JSON parser because the shape is fixed, written by
         * one function on the other side, and flat — adding a JSON dependency to
         * read eight integers would be the wrong trade.
         */
        private fun parse(json: String): Progress =
            Progress(
                delivered = json.longField("delivered"),
                succeeded = json.longField("succeeded"),
                failedAttempts = json.longField("failedAttempts"),
                dlq = json.longField("dlq"),
                duplicates = json.longField("duplicates"),
                resolved = json.longField("resolved"),
                e2eP50Ms = json.doubleField("e2eP50Ms"),
                e2eP99Ms = json.doubleField("e2eP99Ms"),
                kills = json.longField("kills"),
                dlqNeverFailed = json.longField("dlqNeverFailed"),
            )

        private fun String.numberField(name: String): String? =
            Regex("\"$name\"\\s*:\\s*(-?[0-9.]+)").find(this)?.groupValues?.get(1)

        private fun String.longField(name: String): Long = numberField(name)?.toDoubleOrNull()?.toLong() ?: 0L

        private fun String.doubleField(name: String): Double = numberField(name)?.toDoubleOrNull() ?: 0.0
    }
}

/** Thousands separators, because six-digit counts scrolling past are unreadable without them. */
fun Long.pretty(): String = "%,d".format(this)
