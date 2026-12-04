package io.github.kdroidfilter.seforimlibrary.common.db

import com.github.luben.zstd.Zstd
import com.github.luben.zstd.ZstdCompressCtx
import com.github.luben.zstd.ZstdDecompressCtx
import com.github.luben.zstd.ZstdDictCompress
import com.github.luben.zstd.ZstdDictDecompress
import com.github.luben.zstd.util.ZstdVersion
import java.security.MessageDigest
import java.sql.Connection

/**
 * Line text stored as one zstd frame per row, compressed with a single dictionary
 * that the DB carries in [DICT_TABLE].
 *
 * The dictionary, the zstd-jni version and [LEVEL] are frozen: changing any of them
 * changes the bytes of every row, so every patch would carry the whole library.
 * Replace the dictionary only together with a full-rebase schema bump.
 */
object LineContentCompression {
    const val DICT_TABLE: String = "zstd_dict"
    const val LEVEL: Int = 19

    /** Same cap as the app's LineContentCodec.maxLineBytes; a longer line fails the build. */
    const val MAX_LINE_BYTES: Int = 16 * 1024 * 1024
    private const val DICT_RESOURCE = "/zstd/line_content.zdict"

    /** SHA-256 of the bundled dictionary; a mismatch means the resource changed. */
    const val DICT_SHA256: String = "7b08b7c3534c9f9cd0e8f18414b4326aeeb64cfd574cc0f12d83b6f92bd6a396"

    val bundledDictionary: ByteArray by lazy {
        val bytes = checkNotNull(LineContentCompression::class.java.getResourceAsStream(DICT_RESOURCE)) {
            "missing resource $DICT_RESOURCE"
        }.use { it.readBytes() }
        check(sha256(bytes) == DICT_SHA256) { "$DICT_RESOURCE does not match DICT_SHA256" }
        bytes
    }

    val bundledDictionaryId: Long by lazy { Zstd.getDictIdFromDict(bundledDictionary) }

    private const val CHECKSUM = false
    private const val CONTENT_SIZE = true
    private const val DICT_ID = true

    /**
     * Identifies everything that decides a frame's bytes: zstd-jni (and its bundled native
     * build), the frame parameters, the dictionary, and the frames of fixed probe texts.
     */
    fun codecFingerprint(dictionary: ByteArray = bundledDictionary): String {
        val probes = Compressor(dictionary).use { c ->
            CODEC_PROBES.map { c.compress(it.toByteArray(Charsets.UTF_8)) }.fold(ByteArray(0)) { acc, f -> acc + f }
        }
        val descriptor = "zstd-jni=${ZstdVersion.VERSION};native=${System.getProperty("os.name")}/" +
            "${System.getProperty("os.arch")};level=$LEVEL;checksum=$CHECKSUM;contentSize=$CONTENT_SIZE;" +
            "dictID=$DICT_ID;dict=${sha256(dictionary)};probes=${sha256(probes)}"
        return sha256(descriptor.toByteArray(Charsets.UTF_8))
    }

    private val CODEC_PROBES = listOf(
        "",
        "plain ascii",
        "בְּרֵאשִׁית בָּרָא אֱלֹהִים אֵת הַשָּׁמַיִם וְאֵת הָאָרֶץ",
        "<b>אמר רבי יוחנן</b> משום רבי שמעון בן יוחי",
        "ד\"ה ".repeat(500),
    )

    /** 1 when the DB keeps line text compressed (it has [DICT_TABLE]). */
    fun isCompressed(conn: Connection, schema: String = "main"): Boolean =
        conn.prepareStatement("SELECT 1 FROM $schema.sqlite_master WHERE type='table' AND name=?").use { ps ->
            ps.setString(1, DICT_TABLE)
            ps.executeQuery().use { it.next() }
        }

    /** The dictionaries stored in [conn], by zstd dictionary id. */
    fun storedDictionaries(conn: Connection, schema: String = "main"): Map<Long, ByteArray> {
        if (!isCompressed(conn, schema)) return emptyMap()
        return conn.createStatement().use { st ->
            st.executeQuery("SELECT id, dict FROM $schema.$DICT_TABLE ORDER BY id").use { rs ->
                buildMap { while (rs.next()) put(rs.getLong(1), rs.getBytes(2)) }
            }
        }
    }

    /**
     * Not thread-safe; use one per thread. Workers share one [ZstdDictCompress]: a CDict
     * is immutable and costs ~50MiB, so one per worker multiplies native memory.
     */
    class Compressor private constructor(private val dict: ZstdDictCompress, private val ownsDict: Boolean) :
        AutoCloseable {
        constructor(dictionary: ByteArray = bundledDictionary) : this(ZstdDictCompress(dictionary, LEVEL), true)

        /** Borrows [dict]; the caller closes it after every Compressor that uses it. */
        constructor(dict: ZstdDictCompress) : this(dict, false)

        private val ctx = ZstdCompressCtx().apply {
            setLevel(LEVEL)
            setChecksum(CHECKSUM)
            setContentSize(CONTENT_SIZE)
            setDictID(DICT_ID)
            loadDict(dict)
        }

        fun compress(utf8: ByteArray): ByteArray = ctx.compress(utf8)

        override fun close() {
            ctx.close()
            if (ownsDict) dict.close()
        }
    }

    /** Not thread-safe; use one per thread. Like [Compressor], workers may share one [ZstdDictDecompress]. */
    class Decompressor private constructor(
        private val dict: ZstdDictDecompress,
        private val dictId: Long,
        private val ownsDict: Boolean,
    ) : AutoCloseable {
        constructor(dictionary: ByteArray = bundledDictionary) :
            this(ZstdDictDecompress(dictionary), Zstd.getDictIdFromDict(dictionary), true)

        /** Borrows [dict] (whose id is [dictId]); the caller closes it after every Decompressor. */
        constructor(dict: ZstdDictDecompress, dictId: Long) : this(dict, dictId, false)

        private val ctx = ZstdDecompressCtx().apply { loadDict(dict) }

        /** Decodes [frame] only if the app would: exactly one frame, this dictionary's id, a known size within the cap. */
        fun decompress(frame: ByteArray): ByteArray {
            val size = Zstd.getFrameContentSize(frame)
            check(size in 0..MAX_LINE_BYTES.toLong()) {
                "zstd frame content size $size is unknown, invalid or over the reader cap $MAX_LINE_BYTES"
            }
            val frameDictId = Zstd.getDictIdFromFrame(frame)
            check(frameDictId == dictId) { "zstd frame names dictionary $frameDictId, not $dictId" }
            val frameSize = Zstd.findFrameCompressedSize(frame)
            check(frameSize == frame.size.toLong()) { "zstd frame is $frameSize of ${frame.size} bytes" }
            val bytes = ctx.decompress(frame, size.toInt())
            check(bytes.size.toLong() == size) { "zstd frame decoded to ${bytes.size} bytes, not $size" }
            return bytes
        }

        override fun close() {
            ctx.close()
            if (ownsDict) dict.close()
        }
    }

    internal fun sha256(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
}
