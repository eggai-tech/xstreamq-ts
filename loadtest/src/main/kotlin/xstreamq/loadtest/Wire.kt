package xstreamq.loadtest

/**
 * xstreamq's on-the-wire contract, reimplemented from the outside.
 *
 * This file is the whole reason a Kotlin producer is possible at all. xstreamq
 * documents its stream envelope as an **open contract** (see `src/envelope.ts`):
 * a foreign producer may write a bare `{b: <json>}` entry and the TypeScript
 * consumer will decode it, defaulting `rc` to 0. So the load generator does not
 * need to embed Node — it speaks the format directly.
 *
 * Both halves below mirror TypeScript sources. If either drifts, the load test
 * silently stops testing xstreamq and starts testing a fiction:
 *   - fields  ← src/envelope.ts   (FIELD_BODY, FIELD_RETRY, ...)
 *   - keys    ← src/keys.ts       (streamKey, retryKey, dlqKey, retryGroup)
 */

/** Envelope field names. Terse because they repeat on every single entry. */
object Fields {
    const val BODY = "b"
    const val RETRY = "rc"
    const val OID = "oid"
    const val HEADERS = "h"
}

/**
 * Key naming, including the `{hash tag}` that keeps a subscription's three
 * streams in one Redis Cluster slot — which is what lets `reclaim.lua` touch the
 * source and the destination in a single script.
 */
object Keys {
    /** Already-tagged names pass through, so a caller can pin a slot explicitly. */
    fun stream(name: String): String = if (name.contains('{') && name.contains('}')) name else "{$name}"

    fun retry(stream: String, group: String): String = "${stream(stream)}.$group.retry"

    fun dlq(stream: String, group: String): String = "${stream(stream)}.$group.dlq"

    /** The consumer group that reads the retry stream. */
    fun retryGroup(group: String): String = "$group-retry"

    /** The set xstreamq registers every known (stream, group) in. */
    const val REGISTRY = "xstreamq:registry"
}

/**
 * Builds the synthetic message body.
 *
 * Everything the harness needs to audit a run lives in the **body**, not in
 * headers, and that is deliberate. `reclaim.lua` copies every field verbatim and
 * only ever rewrites `rc` / stamps `oid`, so both would in fact survive a
 * retry — but the body is the field xstreamq treats as load-bearing, and a body
 * that fails to decode is the documented poison signal. Auditing on the same
 * field the system under test considers authoritative keeps the accounting
 * honest.
 *
 *   seq  a dense 0..n-1 counter → lets the consumer prove nothing was lost
 *   t    publish wall-clock in epoch millis → end-to-end latency at the handler
 *   pad  filler to reach a realistic payload size
 */
class Payload(padBytes: Int) {
    // No JSON-escaping needed: the pad is a single repeated safe character, and
    // every other value is a number. Keeping a JSON encoder out of the hot path
    // is worth the narrowness.
    private val pad = "x".repeat(padBytes.coerceAtLeast(0))

    fun body(seq: Long, publishedAtMillis: Long): String =
        StringBuilder(pad.length + 48)
            .append("{\"seq\":")
            .append(seq)
            .append(",\"t\":")
            .append(publishedAtMillis)
            .append(",\"pad\":\"")
            .append(pad)
            .append("\"}")
            .toString()

    /** The full entry: a body plus an explicit `rc` of 0, exactly as `publish()` writes it. */
    fun fields(seq: Long, publishedAtMillis: Long): Map<String, String> =
        mapOf(Fields.BODY to body(seq, publishedAtMillis), Fields.RETRY to "0")
}
