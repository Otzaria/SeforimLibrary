package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AcronymizerFetcherTest {
    private val logger = Logger.withTag("AcronymizerFetcherTest")
    private val bytes = "acronymizer sqlite bytes".toByteArray()
    private val pin = AcronymizerPin("20261203", "acronymizer.db", sha256(bytes))

    private fun sha256(data: ByteArray) =
        MessageDigest.getInstance("SHA-256").digest(data).joinToString("") { "%02x".format(it) }

    private fun root(): Path = Files.createTempDirectory("acronymizer-fetcher")

    @Test
    fun `a verified existing file is reused without a download`() {
        val root = root()
        Files.write(root.resolve("acronymizer.db"), bytes)
        val path = AcronymizerFetcher.materialize(pin, root, logger) { _, _ -> error("must not download") }
        assertEquals(bytes.toList(), Files.readAllBytes(path).toList())
    }

    @Test
    fun `a stale or truncated local file is replaced by the pinned release`() {
        for (stale in listOf("older release".toByteArray(), bytes.copyOf(5))) {
            val root = root()
            Files.write(root.resolve("acronymizer.db"), stale)
            var url: String? = null
            val path = AcronymizerFetcher.materialize(pin, root, logger) { u, dest -> url = u; Files.write(dest, bytes) }
            assertEquals("https://github.com/Otzaria/SeforimAcronymizer/releases/download/20261203/acronymizer.db", url)
            assertEquals(bytes.toList(), Files.readAllBytes(path).toList())
            assertFalse(Files.exists(root.resolve("acronymizer.db.partial")))
        }
    }

    @Test
    fun `a download that does not match the pin fails and leaves no file behind`() {
        val root = root()
        Files.write(root.resolve("acronymizer.db"), "stale".toByteArray())
        val error = assertFailsWith<IllegalStateException> {
            AcronymizerFetcher.materialize(pin, root, logger) { _, dest -> Files.write(dest, "moved latest".toByteArray()) }
        }
        assertTrue(error.message!!.contains("expected ${pin.sha256}"), error.message)
        assertFalse(Files.exists(root.resolve("acronymizer.db")))
        assertFalse(Files.exists(root.resolve("acronymizer.db.partial")))
    }

    @Test
    fun `the durable cache serves a verified copy and stores only a matching download`() {
        val cache = root()
        val dest = root().resolve("acronymizer.db.partial")
        AcronymizerFetcher.fetchThroughCache(pin, cache, dest, logger) { Files.write(it, bytes) }
        assertEquals(bytes.toList(), Files.readAllBytes(cache.resolve("${pin.sha256}.db")).toList())
        Files.delete(dest)
        AcronymizerFetcher.fetchThroughCache(pin, cache, dest, logger) { error("must not download") }
        assertEquals(bytes.toList(), Files.readAllBytes(dest).toList())

        Files.write(cache.resolve("${pin.sha256}.db"), "corrupt".toByteArray())
        var downloaded = false
        AcronymizerFetcher.fetchThroughCache(pin, cache, dest, logger) { downloaded = true; Files.write(it, bytes) }
        assertTrue(downloaded)
        assertEquals(bytes.toList(), Files.readAllBytes(cache.resolve("${pin.sha256}.db")).toList())

        val other = root()
        AcronymizerFetcher.fetchThroughCache(pin, other, dest, logger) { Files.write(it, "moved latest".toByteArray()) }
        assertFalse(Files.exists(other.resolve("${pin.sha256}.db")))
    }

    @Test
    fun `unavailable optional cache does not discard a valid download`() {
        val cache = Files.createTempFile("cache-location-is-a-file", ".tmp")
        val dest = root().resolve("acronymizer.db.partial")
        AcronymizerFetcher.fetchThroughCache(pin, cache, dest, logger) { Files.write(it, bytes) }
        assertContentEquals(bytes, Files.readAllBytes(dest))
    }

    @Test
    fun `independent builds can populate the same cold cache concurrently`() {
        val cache = root()
        val workers = 8
        val ready = java.util.concurrent.CountDownLatch(workers)
        val pool = java.util.concurrent.Executors.newFixedThreadPool(workers)
        try {
            val tasks = (1..workers).map {
                pool.submit<Unit> {
                    val dest = root().resolve("acronymizer.db.partial")
                    AcronymizerFetcher.fetchThroughCache(pin, cache, dest, logger) {
                        Files.write(it, bytes)
                        ready.countDown()
                        check(ready.await(10, java.util.concurrent.TimeUnit.SECONDS))
                    }
                    assertContentEquals(bytes, Files.readAllBytes(dest))
                }
            }
            tasks.forEach { it.get(20, java.util.concurrent.TimeUnit.SECONDS) }
            assertContentEquals(bytes, Files.readAllBytes(cache.resolve("${pin.sha256}.db")))
            Files.list(cache).use { files ->
                assertEquals(1L, files.count(), "only the published cache entry remains")
            }
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `the pin is all three properties or none`() {
        assertNull(AcronymizerFetcher.pinFromProperties { null })
        val props = mapOf("acronymizerTag" to "20261203", "acronymizerAsset" to "acronymizer.db", "acronymizerSha256" to pin.sha256)
        assertEquals(pin, AcronymizerFetcher.pinFromProperties(props::get))
        assertFailsWith<IllegalStateException> {
            AcronymizerFetcher.pinFromProperties((props - "acronymizerSha256")::get)
        }
        assertFailsWith<IllegalArgumentException> {
            AcronymizerFetcher.pinFromProperties((props + ("acronymizerSha256" to "ABC"))::get)
        }
    }

    @Test
    fun `latest resolves to the single db asset and its published digest`() {
        val body = """{"tag_name":"20261203","assets":[
            {"name":"acronymizer.db","size":9543680,"digest":"sha256:${pin.sha256}"},
            {"name":"notes.txt","size":3,"digest":null}]}"""
        assertEquals(pin, AcronymizerFetcher.parseRelease(body))
        assertFailsWith<IllegalStateException> {
            AcronymizerFetcher.parseRelease("""{"tag_name":"t","assets":[{"name":"a.db","digest":null}]}""")
        }
        assertFailsWith<IllegalStateException> {
            AcronymizerFetcher.parseRelease(
                """{"tag_name":"t","assets":[{"name":"a.db","digest":"sha256:${pin.sha256}"},{"name":"b.db","digest":"sha256:${pin.sha256}"}]}"""
            )
        }
    }
}
