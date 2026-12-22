package io.github.kdroidfilter.seforimlibrary.common

import kotlin.test.Test
import kotlin.test.assertTrue

class OptimizedHttpClientTest {
    /** A finished tool must exit at once, not when the pool's idle threads time out (60 s). */
    @Test
    fun downloadThreadsDoNotKeepTheJvmAlive() {
        assertTrue(OptimizedHttpClient.downloadExecutor.submit<Boolean> { Thread.currentThread().isDaemon }.get())
    }
}
