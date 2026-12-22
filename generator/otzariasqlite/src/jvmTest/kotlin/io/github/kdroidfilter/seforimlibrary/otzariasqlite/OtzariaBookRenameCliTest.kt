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
import java.sql.Connection
import java.sql.Driver
import java.sql.DriverManager
import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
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
    fun diskAndMemoryAppendPublishEquivalentContentToSeparateDestinations() = fixture { root, source ->
        val base = root.resolve("base.db")
        emptyDatabase(base)
        seedState(base, source)
        val originalDb = Files.readAllBytes(base)
        val originalState = Files.readAllBytes(statePath(base))
        val renames = archive(root, "equivalence", books.filter { it.renamed != it.display })
        val outputs = listOf(false, true).map { inMemory ->
            val output = root.resolve(if (inMemory) "memory.db" else "disk.db")
            Files.copy(statePath(base), statePath(output))
            // The wrappers support a distinct -PbaseDb and -PpersistDb. Phase 1
            // reads the base, while phase 2 must seed from its own new output.
            nextBuildVersion = 20261130
            succeeds(cli(root, output, source, renames, "GenerateLinesKt", inMemory, baseDb = base))
            succeeds(cli(root, output, source, renames, "GenerateLinksKt", inMemory))
            assertCanonicalIdentity(output)
            assertAuthoredLinks(output)
            output
        }
        assertEquals(snapshot(outputs[0], includeTitles = true), snapshot(outputs[1], includeTitles = true))
        assertContentEquals(originalDb, Files.readAllBytes(base), "A separate append destination must preserve the base DB")
        assertContentEquals(originalState, Files.readAllBytes(statePath(base)), "Its allocator must also remain untouched")
    }

    @Test
    fun diskStagesKeepOneConnectionForTheirWrites() = fixture { root, source ->
        val db = root.resolve("connections.db")
        emptyDatabase(db)
        seedState(db, source)
        val noRenames = archive(root, "connections", emptyList())
        for (stage in listOf("GenerateLinesKt", "GenerateLinksKt", "GenerateHavroutaLinksKt")) {
            val result = cli(root, db, source, noRenames, stage, inMemory = false, countConnections = true)
            succeeds(result)
            val opened = result.second.substringAfterLast("connections=").trim().toInt()
            // A handful copy, check and publish the file; one per statement would drop every PRAGMA and the cache.
            assertTrue(opened in 1..20, "$stage opened its database $opened times")
        }
    }

    @Test
    fun finalDisplayTitleAcronymsAreReconciledBeforeDiskPublication() = renamedAcronyms(inMemory = false)

    @Test
    fun finalDisplayTitleAcronymsAreReconciledBeforeMemoryPublication() = renamedAcronyms(inMemory = true)

    private fun renamedAcronyms(inMemory: Boolean) {
        val intermediate = "אהל משה (שם ביניים)"
        val newOnly = books[1]
        val changed = books[2]
        val thirdHistorical = books[3]
        // The three final-title aliases are observed in Acronymizer 20261201.80.
        // Other entries exercise changed terms and canonical-source fallback.
        val entries = mapOf(
            reportedTitle to listOf("פירוש", renamedTitle),
            newOnly.renamed to listOf("אהל משה", newOnly.renamed),
            changed.display to listOf("כינוי ישן"),
            changed.renamed to listOf("אהל משה (הורוביץ) חלק א", changed.renamed),
            thirdHistorical.renamed to listOf("שות אהל משה", thirdHistorical.renamed),
            controlTitle to listOf("ביקורת"),
        )
        fixture(acronymEntries = entries) { root, source ->
            val db = root.resolve("renamed-acronyms.db")
            emptyDatabase(db)
            seedState(db, source)
            val baseline = archive(root, "baseline-acronyms", emptyList())
            succeeds(cli(root, db, source, baseline, "GenerateLinesKt", inMemory))
            succeeds(cli(root, db, source, baseline, "GenerateLinksKt", inMemory))
            val before = snapshot(db).filterKeys { it != "book_acronym" }
            // One id passes through two rules; aliases must use only its final title.
            val rules = books.filter { it.renamed != it.display }.map {
                if (it == newOnly) it.copy(renamed = intermediate) else it
            } + newOnly.copy(display = intermediate)
            val renamed = archive(root, "renamed-acronyms", rules)
            val expected = mapOf(
                renamedTitle to setOf("פירוש"),
                newOnly.renamed to setOf("אהל משה"),
                changed.renamed to setOf("אהל משה (הורוביץ) חלק א"),
                thirdHistorical.renamed to setOf("שות אהל משה"),
                controlTitle to setOf("ביקורת"),
            )
            repeat(2) {
                succeeds(cli(root, db, source, renamed, "GenerateLinesKt", inMemory))
                succeeds(cli(root, db, source, renamed, "GenerateLinksKt", inMemory))
                assertEquals(expected, acronyms(db))
                assertEquals(before, snapshot(db).filterKeys { it != "book_acronym" })
                assertCanonicalIdentity(db)
                assertAuthoredLinks(db)
            }
        }
    }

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

    private fun fixture(
        conflict: Boolean = false,
        acronymEntries: Map<String, List<String>> = mapOf(reportedTitle to listOf("פירוש")),
        action: (Path, Path) -> Unit,
    ) {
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
                }
                var nextTermId = 1
                for ((index, entry) in acronymEntries.entries.withIndex()) {
                    conn.prepareStatement("INSERT INTO Books VALUES (?, ?)").use { statement ->
                        statement.setInt(1, index + 1)
                        statement.setString(2, entry.key)
                        statement.executeUpdate()
                    }
                    for (term in entry.value) {
                        conn.prepareStatement("INSERT INTO Acronyms VALUES (?, ?)").use { statement ->
                            statement.setInt(1, nextTermId)
                            statement.setString(2, term)
                            statement.executeUpdate()
                        }
                        conn.prepareStatement("INSERT INTO BookAcronyms VALUES (?, ?)").use { statement ->
                            statement.setInt(1, index + 1)
                            statement.setInt(2, nextTermId++)
                            statement.executeUpdate()
                        }
                    }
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

    private fun acronyms(db: Path): Map<String, Set<String>> = DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
        conn.createStatement().use { statement ->
            statement.executeQuery("SELECT b.title, a.term FROM book b LEFT JOIN book_acronym a ON a.bookId=b.id ORDER BY b.id, a.term").use { rows ->
                val result = linkedMapOf<String, MutableSet<String>>()
                while (rows.next()) {
                    val terms = result.getOrPut(rows.getString(1)) { linkedSetOf() }
                    rows.getString(2)?.let(terms::add)
                }
                result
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
        baseDb: Path = db,
        countConnections: Boolean = false,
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
            "-DappendExistingDb=true", "-DbaseDb=$baseDb", "-DpersistDb=$db",
            "-DbuildStatePath=${statePath(db)}", "-DbuildVersion=${nextBuildVersion++}",
            "-DgeneratorReportDir=${root.resolve("reports")}", "-DsourceDir=$source",
            "-cp", classpath,
        ) + (if (countConnections) listOf(CountedStage::class.java.name) else emptyList()) + listOf(
            "io.github.kdroidfilter.seforimlibrary.otzariasqlite.$facade",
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

/** Runs the stage named by the first argument and prints how often it opened its database or the candidate of it. */
internal object CountedStage {
    @JvmStatic
    fun main(args: Array<String>) {
        val (stage, db) = args
        val opened = AtomicInteger()
        val sqlite = DriverManager.getDriver("jdbc:sqlite:")
        DriverManager.deregisterDriver(sqlite)
        DriverManager.registerDriver(object : Driver by sqlite {
            override fun connect(url: String, info: Properties?): Connection? {
                if (url.removePrefix("jdbc:sqlite:") in setOf(db, "$db.candidate")) opened.incrementAndGet()
                return sqlite.connect(url, info)
            }
        })
        Class.forName(stage).getMethod("main", Array<String>::class.java).invoke(null, args.copyOfRange(1, args.size))
        println("connections=${opened.get()}")
    }
}
