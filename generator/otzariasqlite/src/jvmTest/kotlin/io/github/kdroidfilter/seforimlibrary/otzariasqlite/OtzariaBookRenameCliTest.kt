package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BookKey
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BookSourceHash
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.sql.DriverManager
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/**
 * Fresh phase-1 append and phase-2 link CLIs, with local source/ForDB inputs.
 *
 * The four title pairs are the MoreBooks regression in Otzaria/otzaria#6234 and
 * the three historical non-Sefaria rules first activated by the same second pass.
 * Names/source keys are real; the short body, metadata and link fixture are synthetic.
 */
class OtzariaBookRenameCliTest {
    private val reportedTitle = "חידושי רמב״ן על כתובות"
    private val renamedTitle = "חידושי הרמב״ן על כתובות"
    private val controlTitle = "ספר ביקורת"
    private var nextBuildVersion = 20261130

    private data class SourceBook(
        val source: String,
        val stem: String,
        val display: String = stem,
        val renamed: String = display,
    )

    private val books = listOf(
        SourceBook("MoreBooks", reportedTitle, renamed = renamedTitle),
        SourceBook("National-LibraryToOtzaria", "אהל משה", renamed = "אהל משה (על משנה תורה)"),
        SourceBook("DictaToOtzaria", "אהל משה (הורוביץ) חלק א", renamed = "אהל משה (על הש\"ס)"),
        SourceBook("DictaToOtzaria", "שות אהל משה", "שו״ת אהל משה", "שו\"ת אהל משה (קרינס)"),
        SourceBook("MoreBooks", controlTitle),
    )

    @Test
    fun freshDiskAppendRenamesOnlyDisplayTitlesAndKeepsIdentityAndLinks() = freshAppend(inMemory = false)

    @Test
    fun freshMemoryAppendRenamesOnlyDisplayTitlesAndKeepsIdentityAndLinks() = freshAppend(inMemory = true)

    @Test
    fun conflictingDisplayTitleDoesNotPublishEitherMemberOfThePair() = fixture(conflict = true) { root, source ->
        val db = root.resolve("published.db")
        emptyDatabase(db)
        seedState(db, source)
        val noRenames = archive(root, "baseline", emptyList())
        succeeds(cli(root, db, source, noRenames, "GenerateLinesKt", inMemory = false))
        succeeds(cli(root, db, source, noRenames, "GenerateLinksKt", inMemory = false))
        val beforeDb = Files.readAllBytes(db)
        val beforeState = Files.readAllBytes(statePath(db))
        // A different rename runs first; the later collision must discard the whole candidate.
        val rules = books.filter { it.renamed != it.display }.drop(1) + books.first()
        val renames = archive(root, "conflict", rules)
        val result = cli(root, db, source, renames, "GenerateLinesKt", inMemory = false)
        assertNotEquals(0, result.first, result.second)
        assertTrue(result.second.contains("already belongs to"), result.second)
        assertContentEquals(beforeDb, Files.readAllBytes(db), "Conflict must preserve the published database")
        assertContentEquals(beforeState, Files.readAllBytes(statePath(db)), "Conflict must preserve its allocator")
        assertFalse(Files.exists(DbPublish.candidatePath(db)))
        assertFalse(Files.exists(DbPublish.candidatePath(statePath(db))))
    }

    private fun freshAppend(inMemory: Boolean) = fixture { root, source ->
        val baseline = root.resolve("baseline.db")
        emptyDatabase(baseline)
        seedState(baseline, source)
        val noRenames = archive(root, "baseline", emptyList())
        succeeds(cli(root, baseline, source, noRenames, "GenerateLinesKt", inMemory))
        succeeds(cli(root, baseline, source, noRenames, "GenerateLinksKt", inMemory))
        val before = snapshot(baseline)
        val beforeTitles = titles(baseline)
        assertEquals(reportedTitle, beforeTitles.getValue(7418L))
        assertTrue(before.getValue("link").isNotEmpty(), "Fixture must exercise authored links")
        assertAuthoredLinks(baseline)
        assertTrue(before.getValue("book_author").isNotEmpty(), "Fixture must carry source metadata")

        // This database has never held any of these books. Only stable allocator
        // keys are carried forward, as in a new Sefaria -> Otzaria release build.
        val fresh = root.resolve("fresh.db")
        emptyDatabase(fresh)
        Files.copy(statePath(baseline), statePath(fresh), StandardCopyOption.REPLACE_EXISTING)
        assertTrue(titles(fresh).isEmpty())
        val renames = archive(root, "renamed", books.filter { it.renamed != it.display })
        succeeds(cli(root, fresh, source, renames, "GenerateLinesKt", inMemory))
        assertEquals(renamedTitle, titles(fresh).getValue(7418L), "A freshly appended MoreBooks title must be renamed")
        succeeds(cli(root, fresh, source, renames, "GenerateLinksKt", inMemory))
        val expectedTitles = beforeTitles.mapValues { (_, old) ->
            books.singleOrNull { it.display == old }?.renamed ?: old
        }
        assertEquals(expectedTitles, titles(fresh))
        assertEquals(
            before, snapshot(fresh),
            "Only book.title may change: canonical refs, source IDs, all line/TOC/link IDs, text and metadata must match",
        )
        assertCanonicalIdentity(fresh)
        assertAuthoredLinks(fresh)

        val once = snapshot(fresh, includeTitles = true)
        // Repeat the actual entry points on an already renamed DB with the same
        // canonical source filenames. Neither ids nor links may accumulate.
        succeeds(cli(root, fresh, source, renames, "GenerateLinesKt", inMemory))
        succeeds(cli(root, fresh, source, renames, "GenerateLinksKt", inMemory))
        assertEquals(once, snapshot(fresh, includeTitles = true))
        assertCanonicalIdentity(fresh)
        assertAuthoredLinks(fresh)
    }

    private fun assertAuthoredLinks(db: Path) {
        DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
            val controlId = conn.prepareStatement("SELECT id FROM book WHERE heRef=?").use { statement ->
                statement.setString(1, controlTitle)
                statement.executeQuery().use { row -> assertTrue(row.next()); row.getLong(1) }
            }
            fun lineId(bookId: Long, index: Int): Long =
                conn.prepareStatement("SELECT id FROM line WHERE bookId=? AND lineIndex=?").use { statement ->
                    statement.setLong(1, bookId)
                    statement.setInt(2, index)
                    statement.executeQuery().use { row -> assertTrue(row.next()); row.getLong(1) }
                }
            val expected = setOf(setOf(lineId(7418L, 1), lineId(controlId, 1)), setOf(lineId(controlId, 3), lineId(7418L, 3)))
            val actual = conn.createStatement().use { statement ->
                statement.executeQuery("SELECT sourceLineId, targetLineId FROM link").use { rows ->
                    buildSet { while (rows.next()) add(setOf(rows.getLong(1), rows.getLong(2))) }
                }
            }
            assertTrue(actual.containsAll(expected), "Both authored endpoint pairs must survive: expected=$expected actual=$actual")
        }
    }

    private fun assertCanonicalIdentity(db: Path) {
        val allocator = InMemoryIdAllocator.load(statePath(db))
        assertEquals(7418L, allocator.peekBookId("MoreBooks", CategoryLabels.bookTitle(reportedTitle)))
        assertEquals(null, allocator.peekBookId("MoreBooks", CategoryLabels.bookTitle(renamedTitle)))
        DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
            conn.createStatement().use { statement ->
                statement.executeQuery("SELECT heRef, heShortDesc FROM book WHERE id=7418").use { row ->
                    assertTrue(row.next())
                    assertEquals(reportedTitle, row.getString(1))
                    assertEquals("תיאור מקור שנשמר", row.getString(2))
                }
                statement.executeQuery("SELECT heRef FROM line WHERE bookId=7418 ORDER BY lineIndex").use { rows ->
                    // Heading lines deliberately have no heRef; regular lines
                    // retain their canonical pre-rename reference exactly.
                    val refs = buildList<String?> { while (rows.next()) add(rows.getString(1)) }
                    assertEquals(listOf(null, "$reportedTitle 2", null, "$reportedTitle 4"), refs)
                }
            }
        }
    }

    private fun seedState(db: Path, source: Path) {
        val allocator = InMemoryIdAllocator.load(path = null)
        allocator.ensureCounterAtLeast(IdTable.BOOK, 7418L)
        assertEquals(7418L, allocator.bookId("MoreBooks", CategoryLabels.bookTitle(reportedTitle)))
        // A prior canonical key must carry its prior import's real source hash;
        // the production continuity gate correctly rejects an unknown lineage.
        val bytes = Files.readAllBytes(source.resolve("אוצריא/בדיקה/0/$reportedTitle.txt"))
        allocator.recordSourceHash(
            BookKey("MoreBooks", CategoryLabels.bookTitle(reportedTitle)),
            BookSourceHash(MessageDigest.getInstance("SHA-256").digest(bytes), 20261129),
        )
        allocator.snapshotTo(statePath(db))
    }

    private fun emptyDatabase(db: Path) {
        JdbcSqliteDriver("jdbc:sqlite:$db").use { driver -> SeforimDb.Schema.create(driver) }
    }

    private fun statePath(db: Path): Path = Path.of("$db.buildstate")

    private fun fixture(conflict: Boolean = false, action: (Path, Path) -> Unit) {
        val root = Files.createTempDirectory("otzaria-book-renames-")
        try {
            val source = Files.createDirectories(root.resolve("source"))
            val sourceBooks = books + if (conflict) listOf(SourceBook("MoreBooks", renamedTitle)) else emptyList()
            val manifest = buildJsonObject {
                for ((index, book) in sourceBooks.withIndex()) {
                    val relative = "אוצריא/בדיקה/$index/${book.stem}.txt"
                    val path = source.resolve(relative)
                    Files.createDirectories(path.parent)
                    Files.writeString(
                        path,
                        "<h1>${book.display}</h1>\nפסקה ראשונה $index\n<h2>סימן א</h2>\nפסקה שנייה $index",
                    )
                    put("${book.source}/$relative", buildJsonObject { put("hash", sha(Files.readAllBytes(path))) })
                }
            }
            Files.writeString(source.resolve("files_manifest_new.json"), Json.encodeToString(manifest))
            writeFilesManifest(source)
            val metadata = buildJsonObject {
                for (book in sourceBooks) {
                    put(book.stem, buildJsonObject {
                        put("title", book.stem)
                        put("author", "מחבר בדיקה")
                        put("pubPlace", "טבריה")
                        put("pubDate", "1900")
                        put("heShortDesc", "תיאור מקור שנשמר")
                        put("order", 12.0)
                    })
                }
            }
            Files.writeString(source.resolve("metadata.json"), Json.encodeToString(metadata))
            DriverManager.getConnection("jdbc:sqlite:${root.resolve("acronymizer.db")}").use { conn ->
                conn.createStatement().use { statement ->
                    statement.execute("CREATE TABLE Books (id INTEGER PRIMARY KEY, title TEXT NOT NULL UNIQUE)")
                    statement.execute("CREATE TABLE Acronyms (id INTEGER PRIMARY KEY, acronym TEXT NOT NULL UNIQUE)")
                    statement.execute("CREATE TABLE BookAcronyms (book_id INTEGER NOT NULL, acronym_id INTEGER NOT NULL)")
                    statement.execute("INSERT INTO Acronyms VALUES (1, 'פירוש')")
                    statement.execute("INSERT INTO BookAcronyms VALUES (1, 1)")
                }
                conn.prepareStatement("INSERT INTO Books VALUES (1, ?)").use { statement ->
                    statement.setString(1, CategoryLabels.bookTitle(reportedTitle))
                    statement.executeUpdate()
                }
            }
            val links = Files.createDirectories(source.resolve("links"))
            for ((from, to, lineNumber) in listOf(Triple(reportedTitle, controlTitle, 2), Triple(controlTitle, reportedTitle, 4))) {
                Files.writeString(
                    links.resolve("${from}_links.json"),
                    """[{"line_index_1":$lineNumber,"heRef_2":"$to $lineNumber","path_2":"$to.txt","line_index_2":$lineNumber,"Conection Type":"commentary"}]""",
                )
            }
            action(root, source)
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }

    private fun archive(root: Path, name: String, rules: List<SourceBook>): Path {
        val archive = root.resolve("$name.zip")
        fun quote(value: String) = "\"" + value.replace("\"", "\"\"") + "\""
        val csv = rules.joinToString("\n", postfix = if (rules.isEmpty()) "" else "\n") {
            "${quote(it.display)},${quote(it.renamed)}"
        }
        ZipOutputStream(Files.newOutputStream(archive)).use { zip ->
            for ((file, content) in mapOf("book_renames.csv" to csv, "title_acronyms.txt" to "שו״ת\nרמב״ן\n")) {
                zip.putNextEntry(ZipEntry("ForDB/$file").apply { time = 0L })
                zip.write(content.toByteArray(Charsets.UTF_8))
                zip.closeEntry()
            }
        }
        return archive
    }

    private fun titles(db: Path): Map<Long, String> = DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
        conn.createStatement().use { statement ->
            statement.executeQuery("SELECT id, title FROM book ORDER BY id").use { rows ->
                buildMap { while (rows.next()) put(rows.getLong(1), rows.getString(2)) }
            }
        }
    }

    private fun snapshot(db: Path, includeTitles: Boolean = false): Map<String, List<Map<String, String?>>> =
        DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
            val tables = conn.createStatement().use { statement ->
                statement.executeQuery(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
                ).use { rows -> buildList { while (rows.next()) add(rows.getString(1)) } }
            }
            tables.associateWith { table ->
                conn.createStatement().use { statement ->
                    statement.executeQuery("SELECT * FROM \"$table\"").use { rows ->
                        val metadata = rows.metaData
                        buildList {
                            while (rows.next()) {
                                add(buildMap {
                                    for (column in 1..metadata.columnCount) {
                                        val name = metadata.getColumnName(column)
                                        if (!includeTitles && table == "book" && name == "title") continue
                                        val raw = rows.getObject(column)
                                        put(name, if (raw is ByteArray) raw.joinToString("") { "%02x".format(it) } else raw?.toString())
                                    }
                                })
                            }
                        }.sortedBy { it.toString() }
                    }
                }
            }
        }

    private fun succeeds(result: Pair<Int, String>) = assertEquals(0, result.first, result.second)

    private fun sha(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

    private fun cli(
        root: Path,
        db: Path,
        source: Path,
        archive: Path,
        facade: String,
        inMemory: Boolean,
    ): Pair<Int, String> {
        val urls = generateSequence(javaClass.classLoader) { it.parent }
            .filterIsInstance<URLClassLoader>().flatMap { it.urLs.asSequence() }
            .filter { it.protocol == "file" }.map { Path.of(it.toURI()).toString() }
        val classpath = (urls + System.getProperty("java.class.path").split(java.io.File.pathSeparator).asSequence())
            .distinct().joinToString(java.io.File.pathSeparator)
        val log = root.resolve("${db.fileName}-$facade-${System.nanoTime()}.log")
        val command = listOf(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
            "--enable-native-access=ALL-UNNAMED",
            "-DforDbArchive=$archive", "-DforDbSha256=${sha(Files.readAllBytes(archive))}",
            "-DappendExistingDb=true", "-DbaseDb=$db", "-DpersistDb=$db",
            "-DbuildStatePath=${statePath(db)}", "-DbuildVersion=${nextBuildVersion++}",
            "-DgeneratorReportDir=${root.resolve("reports")}",
            "-cp", classpath, "io.github.kdroidfilter.seforimlibrary.otzariasqlite.$facade",
            if (inMemory) ":memory:" else db.toString(), source.toString(),
        ) + if (facade == "GenerateLinesKt") listOf(root.resolve("acronymizer.db").toString()) else emptyList()
        val process = ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start()
        if (!process.waitFor(45, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor()
            error("$facade timed out: ${Files.readString(log)}")
        }
        return process.exitValue() to Files.readString(log)
    }
}
