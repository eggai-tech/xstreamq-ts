package xstreamq.loadtest

/** One load run's knobs. Everything has a default so `gradle run` alone does something useful. */
data class Config(
    val redisUri: String = "redis://localhost:6399",
    val stream: String = "loadtest",
    val group: String = "loadtest-service",
    /** Total messages to publish. */
    val messages: Long = 100_000,
    /** Target publish rate in messages/sec. 0 means "as fast as the box allows". */
    val rate: Int = 0,
    /** Virtual threads in the producer fleet. Cheap — this is the point of the exercise. */
    val concurrency: Int = 512,
    /** Pooled Redis sockets. The real, expensive resource the virtual threads contend for. */
    val connections: Int = 64,
    /** Filler bytes in each body, to reach a realistic payload size. */
    val payloadBytes: Int = 128,
    /** `MAXLEN ~` cap on the producer stream. -1 leaves it unbounded. */
    val maxlen: Long = -1,
    /** How long to keep watching after the last publish, waiting for consumers to drain. */
    val drainTimeoutSeconds: Long = 120,
    /** Delete the run's streams and groups before starting. */
    val reset: Boolean = false,
    /** Where to write the machine-readable run report. */
    val report: String = "build/report.json",
) {
    companion object {
        private val USAGE =
            """
            xstreamq load generator — Kotlin + virtual threads

            Usage: gradle run --args="--messages=200000 --rate=5000"

              --redis=<uri>          Redis URI                       (default redis://localhost:6399)
              --stream=<name>        Stream name                     (default loadtest)
              --group=<name>         Consumer group                  (default loadtest-service)
              --messages=<n>         Messages to publish             (default 100000)
              --rate=<n>             Target msgs/sec, 0 = unbounded  (default 0)
              --concurrency=<n>      Producer virtual threads        (default 512)
              --connections=<n>      Pooled Redis sockets            (default 64)
              --payload=<bytes>      Filler bytes per body           (default 128)
              --maxlen=<n>           MAXLEN ~ cap, -1 = unbounded    (default -1)
              --drain-timeout=<s>    Seconds to wait for drain       (default 120)
              --report=<path>        JSON report output              (default build/report.json)
              --reset                Delete streams/groups first
              --help                 This text
            """.trimIndent()

        /** Parse `--key=value` / `--flag` arguments. Returns null when help was requested. */
        fun parse(args: Array<String>): Config? {
            if (args.any { it == "--help" || it == "-h" }) {
                println(USAGE)
                return null
            }

            var config = Config()
            for (arg in args) {
                val (key, value) =
                    if (arg.contains('=')) arg.substringBefore('=') to arg.substringAfter('=') else arg to ""

                config =
                    when (key) {
                        "--redis" -> config.copy(redisUri = value)
                        "--stream" -> config.copy(stream = value)
                        "--group" -> config.copy(group = value)
                        "--messages" -> config.copy(messages = value.toLong())
                        "--rate" -> config.copy(rate = value.toInt())
                        "--concurrency" -> config.copy(concurrency = value.toInt())
                        "--connections" -> config.copy(connections = value.toInt())
                        "--payload" -> config.copy(payloadBytes = value.toInt())
                        "--maxlen" -> config.copy(maxlen = value.toLong())
                        "--drain-timeout" -> config.copy(drainTimeoutSeconds = value.toLong())
                        "--report" -> config.copy(report = value)
                        "--reset" -> config.copy(reset = true)
                        else -> error("unknown argument: $arg\n\n$USAGE")
                    }
            }
            require(config.messages > 0) { "--messages must be positive" }
            require(config.concurrency > 0) { "--concurrency must be positive" }
            require(config.connections > 0) { "--connections must be positive" }
            return config
        }
    }
}
