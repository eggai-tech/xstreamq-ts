plugins {
    kotlin("jvm") version "2.3.21"
    application
}

repositories {
    mavenCentral()
}

dependencies {
    // Jedis is deliberately the *blocking* client. A non-blocking client (Lettuce)
    // would make virtual threads pointless: the whole demonstration is thousands of
    // threads parked on a synchronous socket read, which is exactly what Loom is for.
    implementation("redis.clients:jedis:6.0.0")
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
    // Transitive via Jedis, but declared because Main configures the pool directly.
    implementation("org.apache.commons:commons-pool2:2.12.0")
}

// Kotlin 2.3 emits at most JVM 25 bytecode, so javac is pinned to match rather than
// defaulting to the JDK 26 it runs on. This is a *compile* target only — the run
// still happens on 26, which is what the virtual-thread behaviour depends on
// (JEP 491, no carrier pinning under `synchronized`).
kotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_25)
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(25)
}

application {
    mainClass.set("xstreamq.loadtest.MainKt")
    // -Djdk.tracePinnedThreads is gone in modern JDKs; the JFR event is the way now.
    applicationDefaultJvmArgs = listOf("-Xmx1g")
}

tasks.withType<JavaExec>().configureEach {
    // Let `gradle run --args="..."` pass through, and keep stdout unbuffered so the
    // live progress lines actually stream.
    standardInput = System.`in`
}
