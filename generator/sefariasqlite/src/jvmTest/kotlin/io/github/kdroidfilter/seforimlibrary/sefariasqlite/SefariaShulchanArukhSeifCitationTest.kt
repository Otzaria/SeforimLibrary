package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import org.junit.Test
import java.nio.file.Files
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// Otzaria/otzaria#8042, Otzaria/otzaria-library#1560: blank rows from a comment on
// שולחן ערוך to other se'ifim of its siman are citations, not commentary.
class SefariaShulchanArukhSeifCitationTest {
    private val yorehDeahMeta = BookMeta(
        isBaseBook = true, categoryLevel = 0, priorityRank = 0, topCategoryEn = "Halakhah",
        enTitle = "Shulchan Arukh, Yoreh De'ah",
    )
    private val commentaryMeta = BookMeta(
        isBaseBook = false, categoryLevel = 2, priorityRank = null,
        dependence = Dependence.COMMENTARY, baseTextBookIds = setOf(BASE),
    )

    // From the 2026-12-17 export: Siftei Kohen 189:50:1 is typed on se'if 18 and
    // cites se'if 25 ("כדלקמן סכ"ה"), which the export ships as a blank row.
    private val homes = mapOf(
        "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1" to setOf("Shulchan Arukh, Yoreh De'ah 189:18"),
        "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1" to setOf("Shulchan Arukh, Yoreh De'ah 69:6-8"),
    )

    private fun infer(
        comment: String,
        base: String,
        seifHomes: Map<String, Set<String>> = homes,
        baseMeta: BookMeta = yorehDeahMeta,
    ): ConnectionType? = inferBlankConnectionType(
        COMMENT, BASE, commentaryMeta, baseMeta, comment, base, seifHomes = seifHomes,
    )

    @Test
    fun citedSeifOutsideTheTypedHomeIsAReference() {
        assertEquals(ConnectionType.REFERENCE,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25"))
        // Either CSV column order.
        assertEquals(ConnectionType.REFERENCE, inferBlankConnectionType(
            BASE, COMMENT, yorehDeahMeta, commentaryMeta,
            "Shulchan Arukh, Yoreh De'ah 189:25", "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1",
            seifHomes = homes,
        ))
    }

    @Test
    fun theTypedHomeAndSeifimInsideAHomeRangeStayCommentary() {
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:18"))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1", "Shulchan Arukh, Yoreh De'ah 69:7"))
        assertEquals(ConnectionType.REFERENCE,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1", "Shulchan Arukh, Yoreh De'ah 69:20"))
    }

    @Test
    fun aCommentWithoutTypedRowsKeepsItsBlankRows() {
        // Nothing independent says which se'if it is on, so the row is left as it was.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Pitchei Teshuva on Shulchan Arukh, Yoreh De'ah 102:8", "Shulchan Arukh, Yoreh De'ah 102:4"))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25",
                seifHomes = emptyMap()))
    }

    @Test
    fun otherBasesAreNotTouched() {
        val turMeta = yorehDeahMeta.copy(enTitle = "Tur, Yoreh De'ah")
        assertEquals(ConnectionType.COMMENTARY, infer(
            "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25",
            baseMeta = turMeta,
        ))
    }

    @Test
    fun onlyTheFourPartsAreShulchanArukhBases() {
        assertTrue(isShulchanArukhBaseText(yorehDeahMeta))
        assertTrue(isShulchanArukhBaseText(yorehDeahMeta.copy(enTitle = "Shulchan Arukh, Choshen Mishpat")))
        assertFalse(isShulchanArukhBaseText(yorehDeahMeta.copy(enTitle = "Shulchan Arukh HaRav")))
        assertFalse(isShulchanArukhBaseText(commentaryMeta.copy(enTitle = "Shulchan Arukh, Yoreh De'ah")))
        assertFalse(isShulchanArukhBaseText(null))
    }

    @Test
    fun csvPreScanAndDatabaseInsertionPreserveHomesAndDemoteCitationsInEveryPart() = runBlocking {
        val root = Files.createTempDirectory("seforim-seif-citation")
        try {
            for (part in listOf("Orach Chayim", "Yoreh De'ah", "Even HaEzer", "Choshen Mishpat")) {
                val base = "Shulchan Arukh, $part"
                val comment = "Commentary on $base"
                val links = Files.createDirectories(root.resolve(part))
                // Split the home and citations across files, with both column orientations.
                Files.writeString(links.resolve("homes.csv"),
                    "Citation 1,Citation 2,Conection Type\n\"$base 69:6-8\",\"$comment 69:31:1\",commentary\n")
                Files.writeString(links.resolve("citations.csv"),
                    "Citation 1,Citation 2,Conection Type\n" +
                        "\"$comment 69:31:1\",\"$base 69:7\",\n" +
                        "\"$base 69:20\",\"$comment 69:31:1\",\n" +
                        "\"$comment 69:32:1\",\"$base 69:20\",\n")

                val driver = JdbcSqliteDriver("jdbc:sqlite::memory:")
                SeforimDb.Schema.create(driver)
                val repo = SeforimRepository(":memory:", driver)
                try {
                    val source = repo.insertSource("Sefaria")
                    val category = repo.insertCategory(Category(0, null, "הלכה", level = 0, order = 1))
                    for ((id, title) in listOf(BASE to base, COMMENT to comment)) {
                        repo.insertBook(Book(
                            id = id, categoryId = category, sourceId = source, title = title, heRef = title,
                            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
                            isBaseBook = id == BASE, totalLines = 3,
                            hasAltStructures = false, hasTeamim = false, hasNekudot = false,
                        ))
                    }
                    val entries = listOf(
                        RefEntry("$base 69:6", "סעיף ו", base, 1),
                        RefEntry("$base 69:7", "סעיף ז", base, 2),
                        RefEntry("$base 69:8", "סעיף ח", base, 3),
                        RefEntry("$base 69:20", "סעיף כ", base, 4),
                        RefEntry("$comment 69:31:1", "ס״ק לא", comment, 1),
                        RefEntry("$comment 69:32:1", "ס״ק לב", comment, 2),
                    )
                    val lines = entries.mapIndexed { index, ref ->
                        Line((index + 1).toLong(), if (ref.path == base) BASE else COMMENT,
                            ref.lineIndex - 1, ref.ref, ref.heRef)
                    }
                    repo.insertLinesBatch(lines)
                    SefariaLinksImporter(repo, IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo),
                        Logger.withTag("SeifCitationImportTest")).processLinksInParallel(
                        linksDir = links,
                        refsByCanonical = entries.associate { canonicalCitation(it.ref) to listOf(it) },
                        refsByBase = entries.associateBy { canonicalBase(it.ref) },
                        lineKeyToId = entries.zip(lines).associate { (ref, line) -> (ref.path to line.lineIndex) to line.id },
                        lineIdToBookId = lines.associate { it.id to it.bookId },
                        bookMetaById = mapOf(BASE to yorehDeahMeta.copy(enTitle = base), COMMENT to commentaryMeta),
                        refsByPath = entries.groupBy { it.path },
                    )
                    val types = driver.getConnection().createStatement().use { statement ->
                        statement.executeQuery(
                            "SELECT l.sourceLineId, l.targetLineId, ct.name FROM link l " +
                                "JOIN connection_type ct ON ct.id=l.connectionTypeId"
                        ).use { rows -> buildMap {
                            while (rows.next()) put(rows.getLong(1) to rows.getLong(2), rows.getString(3))
                        } }
                    }
                    assertEquals("COMMENTARY", types[1L to 5L], part)
                    assertEquals("COMMENTARY", types[2L to 5L], part)
                    assertEquals("REFERENCE", types[4L to 5L], part)
                    assertEquals("COMMENTARY", types[4L to 6L], part)
                } finally {
                    repo.close()
                }
            }
        } finally {
            root.toFile().deleteRecursively()
        }
    }

    private companion object {
        const val COMMENT = 1L
        const val BASE = 2L
    }
}
