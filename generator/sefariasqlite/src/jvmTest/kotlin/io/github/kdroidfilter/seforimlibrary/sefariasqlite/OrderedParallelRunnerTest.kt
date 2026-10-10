package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlinx.coroutines.runBlocking
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** Phase-2 ids are allocated in consume order, so the runner must hand results back in submit order. */
class OrderedParallelRunnerTest {

    @Test
    fun resultsComeBackInSubmissionOrderUnderRandomCompletionTiming() {
        for (threads in listOf(1, 2, 4, 8)) {
            for (seed in 1..3) {
                val random = Random(seed * 31 + threads)
                val delays = List(400) { random.nextLong(0, 3) }
                val consumed = ArrayList<Int>()
                runBlocking {
                    OrderedParallelRunner<Int>(threads, maxInFlight = threads * 2).use { runner ->
                        val consume: suspend (Int) -> Unit = { consumed.add(it) }
                        for (i in delays.indices) {
                            runner.submit({ Thread.sleep(delays[i]); i }, consume)
                        }
                        runner.drain(consume)
                    }
                }
                assertEquals(delays.indices.toList(), consumed, "threads=$threads seed=$seed")
            }
        }
    }

    @Test
    fun pendingTasksNeverExceedTheWindow() {
        val outstanding = AtomicInteger()
        var peak = 0
        runBlocking {
            OrderedParallelRunner<Int>(threads = 4, maxInFlight = 3).use { runner ->
                val consume: suspend (Int) -> Unit = { outstanding.decrementAndGet() }
                repeat(200) { i ->
                    runner.submit({ Thread.sleep((i % 3).toLong()); i }, consume)
                    peak = maxOf(peak, outstanding.incrementAndGet())
                }
                runner.drain(consume)
            }
        }
        assertEquals(0, outstanding.get())
        assertTrue(peak <= 3, "peak $peak exceeds the window")
    }

    @Test
    fun aFailedTaskFailsTheCallerAtItsPositionAndLaterResultsAreNeverConsumed() {
        val boom = IllegalStateException("boom at 7")
        val consumed = ArrayList<Int>()
        val thrown = assertFailsWith<IllegalStateException> {
            runBlocking {
                OrderedParallelRunner<Int>(threads = 4, maxInFlight = 8).use { runner ->
                    val consume: suspend (Int) -> Unit = { consumed.add(it) }
                    for (i in 0 until 50) {
                        // Later tasks finish first, so out-of-order completion is exercised.
                        runner.submit({ if (i == 7) throw boom; Thread.sleep(if (i < 7) 5 else 0); i }, consume)
                    }
                    runner.drain(consume)
                }
            }
        }
        assertSame(boom, thrown)
        assertEquals((0 until 7).toList(), consumed)
    }

    @Test
    fun invalidSizesAreRejected() {
        assertFailsWith<IllegalArgumentException> { OrderedParallelRunner<Int>(threads = 0, maxInFlight = 1) }
        assertFailsWith<IllegalArgumentException> { OrderedParallelRunner<Int>(threads = 1, maxInFlight = 0) }
    }

    @Test
    fun threadCountAcceptsOnlyPositiveIntegers() {
        assertEquals(Runtime.getRuntime().availableProcessors(), parseThreadCount("linkerThreads", null))
        assertEquals(1, parseThreadCount("linkerThreads", "1"))
        assertEquals(6, parseThreadCount("linkerThreads", " 6 "))
        for (bad in listOf("", "0", "-2", "four", "1.5", "true")) {
            val error = assertFailsWith<IllegalArgumentException>(bad) { parseThreadCount("linkerThreads", bad) }
            assertTrue(error.message.orEmpty().contains("linkerThreads"), "$bad: ${error.message}")
        }
    }
}
