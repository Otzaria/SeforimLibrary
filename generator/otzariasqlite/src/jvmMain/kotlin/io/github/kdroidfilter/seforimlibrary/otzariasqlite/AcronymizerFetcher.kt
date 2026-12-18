package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.OptimizedHttpClient
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.security.MessageDigest

/** One SeforimAcronymizer release asset, bound to its sha256. */
data class AcronymizerPin(val tag: String, val asset: String, val sha256: String) {
    init {
        require(TAG.matches(tag)) { "invalid acronymizer tag '$tag'" }
        require(ASSET.matches(asset)) { "invalid acronymizer asset '$asset'" }
        require(SHA256.matches(sha256)) { "invalid acronymizer sha256 '$sha256'" }
    }

    val downloadUrl: String get() = "https://github.com/$REPO/releases/download/$tag/$asset"

    companion object {
        const val REPO = "Otzaria/SeforimAcronymizer"
        private val TAG = Regex("[A-Za-z0-9._-]{1,100}")
        private val ASSET = Regex("[A-Za-z0-9._-]{1,100}\\.db")
        private val SHA256 = Regex("[0-9a-f]{64}")
    }
}

object AcronymizerFetcher {
    // The Otzaria fork: it carries acronyms for Otzaria-only titles and renames.
    // Deliberately unpinned across builds (latest every build), but resolved once and verified by digest.
    private const val LATEST_API = "https://api.github.com/repos/${AcronymizerPin.REPO}/releases/latest"
    private const val USER_AGENT = "SeforimLibrary-AcronymizerFetcher/1.0"
    private val PIN_PROPERTIES = listOf("acronymizerTag", "acronymizerAsset", "acronymizerSha256")

    /** Ensure the resolved acronymizer DB is at build/acronymizer/acronymizer.db (relative to CWD), byte-verified. */
    fun ensureLocalDb(logger: Logger): Path {
        val pin = pinFromProperties(System::getProperty) ?: resolveLatest(logger)
        return materialize(pin, Paths.get("build", "acronymizer"), logger) { url, dest ->
            fetchThroughCache(pin, durableCacheDir(), dest, logger) { target ->
                OptimizedHttpClient.downloadFile(url, target, USER_AGENT, logger, "Downloading acronymizer DB")
            }
        }
    }

    /** Per-host cache that outlives the build dir, beside the Sefaria image cache. */
    private fun durableCacheDir(): Path {
        val base = System.getenv("XDG_CACHE_HOME")?.takeIf(String::isNotEmpty)
            ?: Paths.get(System.getProperty("user.home"), ".cache").toString()
        return Paths.get(base, "seforimlibrary", "acronymizer")
    }

    /**
     * Fills [dest] from `<cacheDir>/<sha256>.db` when that file hashes to the pin;
     * otherwise downloads, and stores a download that matches the pin.
     * Cache I/O is best effort; [materialize] still verifies [dest] against the pin either way.
     */
    fun fetchThroughCache(pin: AcronymizerPin, cacheDir: Path, dest: Path, logger: Logger, download: (Path) -> Unit) {
        val cached = cacheDir.resolve("${pin.sha256}.db")
        try {
            if (Files.isRegularFile(cached) && sha256(cached) == pin.sha256) {
                Files.copy(cached, dest, StandardCopyOption.REPLACE_EXISTING)
                logger.i { "Acronymizer ${pin.tag}/${pin.asset} taken from the cache at $cached (sha256 verified)" }
                return
            }
        } catch (error: IOException) {
            logger.w(error) { "Cannot read acronymizer cache at $cached; downloading instead" }
        }
        download(dest)
        if (sha256(dest) != pin.sha256) return
        var partial: Path? = null
        try {
            Files.createDirectories(cacheDir)
            // Independent builds share the cache, but must never share a staging file.
            partial = Files.createTempFile(cacheDir, "${pin.sha256}.", ".partial")
            Files.copy(dest, partial, StandardCopyOption.REPLACE_EXISTING)
            Files.move(partial, cached, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } catch (error: IOException) {
            // The verified download remains usable even if this optional cache is unavailable.
            logger.w(error) { "Cannot populate acronymizer cache at $cached; using the verified download" }
        } finally {
            partial?.let {
                try {
                    Files.deleteIfExists(it)
                } catch (error: IOException) {
                    logger.w(error) { "Cannot remove acronymizer cache staging file $it" }
                }
            }
        }
    }

    /** The pin a caller passed (all three properties or none); null means "resolve latest now". */
    fun pinFromProperties(read: (String) -> String?): AcronymizerPin? {
        val values = PIN_PROPERTIES.map { read(it)?.takeIf(String::isNotEmpty) }
        if (values.all { it == null }) return null
        check(values.all { it != null }) { "acronymizer pin needs all of $PIN_PROPERTIES, got $values" }
        return AcronymizerPin(values[0]!!, values[1]!!, values[2]!!)
    }

    fun resolveLatest(logger: Logger): AcronymizerPin =
        parseRelease(OptimizedHttpClient.fetchJson(LATEST_API, USER_AGENT, logger)).also {
            logger.i { "Resolved latest acronymizer release ${it.tag}: ${it.asset} sha256=${it.sha256}" }
        }

    /** The single .db asset of a release, with the sha256 digest GitHub publishes for it. */
    fun parseRelease(body: String): AcronymizerPin {
        val release = Json.parseToJsonElement(body).jsonObject
        val tag = release.getValue("tag_name").jsonPrimitive.content
        val assets = release.getValue("assets").jsonArray.map { it.jsonObject }
            .filter { it.string("name").endsWith(".db") }
        check(assets.size == 1) { "acronymizer release $tag must carry exactly one .db asset, found ${assets.size}" }
        val digest = assets[0].string("digest")
        check(digest.startsWith("sha256:")) { "acronymizer release $tag publishes no sha256 digest for its .db asset" }
        return AcronymizerPin(tag, assets[0].string("name"), digest.removePrefix("sha256:"))
    }

    /**
     * Reuses an existing file only when its sha256 equals the pin; anything else is
     * deleted and re-downloaded, and a download that does not match the pin fails.
     */
    fun materialize(pin: AcronymizerPin, root: Path, logger: Logger, download: (String, Path) -> Unit): Path {
        val dbPath = root.resolve("acronymizer.db")
        if (Files.isRegularFile(dbPath) && sha256(dbPath) == pin.sha256) {
            logger.i { "Acronymizer ${pin.tag}/${pin.asset} already at $dbPath (sha256 verified)" }
            return dbPath
        }
        Files.deleteIfExists(dbPath)
        Files.createDirectories(root)
        val partial = root.resolve("acronymizer.db.partial")
        Files.deleteIfExists(partial)
        logger.i { "Fetching acronymizer ${pin.tag}/${pin.asset} (${pin.downloadUrl})" }
        download(pin.downloadUrl, partial)
        val actual = sha256(partial)
        if (actual != pin.sha256) {
            Files.deleteIfExists(partial)
            error("acronymizer ${pin.tag}/${pin.asset} downloaded as sha256 $actual, expected ${pin.sha256}")
        }
        Files.move(partial, dbPath, StandardCopyOption.ATOMIC_MOVE)
        logger.i { "Acronymizer ${pin.tag}/${pin.asset} ready at $dbPath (sha256 ${pin.sha256})" }
        return dbPath
    }

    private fun JsonObject.string(key: String): String = getValue(key).jsonPrimitive.content

    private fun sha256(path: Path): String {
        val digest = MessageDigest.getInstance("SHA-256")
        Files.newInputStream(path).use { input ->
            val buffer = ByteArray(1 shl 20)
            while (true) {
                val read = input.read(buffer)
                if (read < 0) break
                digest.update(buffer, 0, read)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }
}
