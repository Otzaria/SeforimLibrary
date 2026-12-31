package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.sql.DriverManager
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ForDbEarlyCheckTest {
    private fun description(path: String, record: Int = 2) =
        CategoryDescriptionOverride(record, path, DescriptionEdit.Keep, DescriptionEdit.Keep)

    private fun unreachable(
        paths: List<List<String>>,
        descriptions: List<String> = emptyList(),
        renames: List<CategoryRename> = emptyList(),
        categoryMoves: List<CategoryMove> = emptyList(),
        bookMoves: List<BookMove> = emptyList(),
    ): List<String> {
        val bound = CategoryTreeBound()
        paths.forEach(bound::add)
        return bound.unreachableForDbRows(
            renames, categoryMoves, bookMoves, descriptions.mapIndexed { i, p -> description(p, i + 2) },
        )
    }

    @Test
    fun `a description of a category no source creates fails like run 39846448214`() {
        val failures = unreachable(
            listOf(listOf("תלמוד בבלי", "אחרונים", "פני יהושע")),
            listOf("תלמוד בבלי/אחרונים", "תלמוד בבלי/אחרונים/תבואות השדה"),
        )
        assertEquals(listOf("sefaria_category_changes.csv record 3: 'תלמוד בבלי/אחרונים/תבואות השדה'"), failures)
    }

    @Test
    fun `a library folder filed into a comparable category reaches its path`() {
        val paths = listOf(listOf("תנ״ך", "תורה")) + listOf(listOf("תנ\"ך"), listOf("תנ\"ך", "פירושים"))
        assertEquals(emptyList(), unreachable(paths, listOf("תנ״ך/פירושים", "תנ״ך/תורה")))
    }

    @Test
    fun `order rows are reported, not failed, and reach paths made by renames and category moves`() {
        val bound = CategoryTreeBound()
        bound.add(listOf("מדרש", "מדרש רבה"))
        bound.add(listOf("הלכה", "ראשונים על השולחן ערוך"))
        bound.add(listOf("הלכה", "אחרונים"))
        bound.add(listOf("תנ\"ך"))
        val renames = listOf(CategoryRename("ראשונים על", "ראשונים", CategoryMatchMode.Prefix))
        val moves = listOf(CategoryMove("מדרש/מדרש רבה", "הלכה/אחרונים"))
        val rows = listOf(
            "$CATEGORY_ORDER_FILE record 2" to "תנ״ך",
            "$CATEGORY_ORDER_FILE record 3" to "הלכה/ראשונים",
            "$BOOK_ORDER_FILE record 2 ('א')" to "הלכה/אחרונים/מדרש רבה",
            "$BOOK_ORDER_FILE record 3 ('ב')" to "מדרש/חסר",
        )
        assertEquals(
            listOf("$BOOK_ORDER_FILE record 3 ('ב'): 'מדרש/חסר'"),
            bound.unreachableOrderPaths(renames, moves, emptyList(), rows),
        )
        assertEquals(emptyList(), bound.unreachableForDbRows(renames, moves, emptyList(), emptyList()))
    }

    @Test
    fun `renames reach every title they can give, in order and by prefix`() {
        val renames = listOf(
            CategoryRename("ראשונים על", "ראשונים", CategoryMatchMode.Prefix),
            CategoryRename("א", "ב", CategoryMatchMode.Exact),
            CategoryRename("ב", "ג", CategoryMatchMode.Exact),
        )
        val paths = listOf(listOf("הלכה", "ראשונים על השולחן ערוך", "ספר"), listOf("א", "בן"))
        assertEquals(emptyList(), unreachable(paths, listOf("הלכה/ראשונים/ספר", "ג/בן", "א/בן"), renames))
        assertEquals(1, unreachable(paths, listOf("ב/אחר"), renames).size)
    }

    @Test
    fun `category moves carry the subtree and need their destination parent`() {
        val paths = listOf(listOf("הלכה", "שולחן ערוך הרב", "חלק"), listOf("הלכה", "אחרונים"))
        val move = CategoryMove("הלכה/שולחן ערוך הרב", "הלכה/אחרונים")
        assertEquals(emptyList(), unreachable(paths, listOf("הלכה/אחרונים/שולחן ערוך הרב/חלק"), categoryMoves = listOf(move)))
        // Already applied: the source no longer resolves but its leaf sits under the destination.
        val applied = listOf(listOf("הלכה", "אחרונים", "שולחן ערוך הרב"))
        assertEquals(emptyList(), unreachable(applied, categoryMoves = listOf(move)))
        assertEquals(
            listOf("category_moves.csv: destination parent 'חסר/אחרונים' of 'הלכה/שולחן ערוך הרב'"),
            unreachable(paths, categoryMoves = listOf(CategoryMove("הלכה/שולחן ערוך הרב", "חסר/אחרונים"))),
        )
        assertEquals(
            listOf("category_moves.csv: source 'הלכה/חסר'"),
            unreachable(paths, categoryMoves = listOf(CategoryMove("הלכה/חסר", "הלכה/אחרונים"))),
        )
    }

    @Test
    fun `a category move creates only its destination parent's leaf`() {
        val paths = listOf(listOf("תנ״ך", "אחרונים", "אדרת אליהו"))
        val move = CategoryMove("תנ״ך/אחרונים/אדרת אליהו", "תנ״ך/אחרונים/הגר״א")
        assertEquals(
            emptyList(),
            unreachable(paths, listOf("תנ״ך/אחרונים/הגר״א", "תנ״ך/אחרונים/הגר״א/אדרת אליהו"), categoryMoves = listOf(move)),
        )
        assertEquals(
            listOf("category_moves.csv: destination parent 'תנ״ך/חסר/הגר״א' of 'תנ״ך/אחרונים/אדרת אליהו'"),
            unreachable(paths, categoryMoves = listOf(CategoryMove("תנ״ך/אחרונים/אדרת אליהו", "תנ״ך/חסר/הגר״א"))),
        )
    }

    @Test
    fun `a book move creates only its leaf`() {
        val paths = listOf(listOf("הלכה", "מקור"), listOf("הלכה", "יעד"))
        val move = BookMove("ספר", "הלכה/מקור", "הלכה/יעד/חדש")
        assertEquals(emptyList(), unreachable(paths, listOf("הלכה/יעד/חדש"), bookMoves = listOf(move)))
        assertEquals(
            listOf(
                "book_moves.csv: source 'הלכה/חסר' of 'ספר'",
                "book_moves.csv: destination parent of 'חסר/יעד/חדש' for 'ספר'",
            ),
            unreachable(paths, bookMoves = listOf(BookMove("ספר", "הלכה/חסר", "חסר/יעד/חדש"))),
        )
    }

    @Test
    fun `library folders become the Otzaria category paths`() {
        val root = Files.createTempDirectory("early-check-library").resolve("אוצריא")
        Files.createDirectories(root.resolve("תנך/תורה"))
        Files.createDirectories(root.resolve("הלכה"))
        Files.writeString(root.resolve("הלכה/ספר.txt"), "")
        assertEquals(
            setOf(listOf("תנ״ך"), listOf("תנ״ך", "תורה"), listOf("הלכה")),
            otzariaFolderCategoryPaths(root).toSet(),
        )
    }

    // ─── The real entry point, in a fresh JVM with a pinned ForDB archive ───

    @Test
    fun `the historical failure stops the import before its first row`() = withFixture { root ->
        val result = runImport(root, withFolder = false)
        assertTrue(result.first != 0, result.second)
        assertTrue("ForDB early check FAILED" in result.second, result.second)
        assertTrue("record 2: 'תלמוד בבלי/אחרונים/תבואות השדה'" in result.second, result.second)
        assertFalse("Inserting books and lines" in result.second, result.second)
        assertEquals(0, count(root, "book"))
    }

    @Test
    fun `the import goes on once the library creates the category`() = withFixture { root ->
        val result = runImport(root, withFolder = true)
        assertEquals(0, result.first, result.second)
        assertTrue("ForDB early check passed" in result.second, result.second)
        assertEquals(1, count(root, "book"))
    }

    @Test
    fun `an unlisted book that no source has stops the import, and a library or Sefaria one does not`() = withFixture { root ->
        writeArchive(root.resolve("fordb.zip"), "ספר בדיקה מוקדמת,תלמוד בבלי/אחרונים,1\nספר ספרייה,מדף שגוי,0\nאין כזה,הלכה,1\n")
        val result = runImport(root, withFolder = true)
        assertTrue(result.first != 0, result.second)
        assertTrue("1 row(s) of $UNLISTED_BOOKS_FILE" in result.second, result.second)
        assertTrue("'אין כזה' in 'הלכה'" in result.second, result.second)
        assertEquals(0, count(root, "book"))

        writeArchive(root.resolve("fordb.zip"), "ספר בדיקה מוקדמת,תלמוד בבלי/אחרונים,1\nספר ספרייה,מדף שגוי,0\n")
        val passed = runImport(root, withFolder = true)
        assertEquals(0, passed.first, passed.second)
    }

    @Test
    fun `a partial book that no source has stops the import, and a library or Sefaria one does not`() = withFixture { root ->
        val known = "\"Sefaria\",\"ספר בדיקה מוקדמת\"\n\"MoreBooks\",\"ספר ספרייה\"\n"
        writeArchive(root.resolve("fordb.zip"), partialRows = known + "\"MoreBooks\",\"אין כזה\"\n")
        val result = runImport(root, withFolder = true)
        assertTrue(result.first != 0, result.second)
        assertTrue("1 row(s) of $PARTIAL_BOOKS_FILE" in result.second, result.second)
        assertTrue("'אין כזה' in 'MoreBooks'" in result.second, result.second)
        assertEquals(0, count(root, "book"))

        writeArchive(root.resolve("fordb.zip"), partialRows = known)
        val passed = runImport(root, withFolder = true)
        assertEquals(0, passed.first, passed.second)
    }

    @Test
    fun `a book nobody approved stays out, and with no other book the import stops`() = withFixture { root ->
        approveBooks(root, "ספר אחר לגמרי")
        val result = runImport(root, withFolder = true)
        assertTrue(result.first != 0, result.second)
        assertTrue("The selection approves no book" in result.second, result.second)
        assertEquals(0, count(root, "book"))
    }

    @Test
    fun `an unreadable list stops the import`() = withFixture { root ->
        Files.writeString(selectionList(root, "authors_whitelist.txt"), "")
        val result = runImport(root, withFolder = true)
        assertTrue(result.first != 0, result.second)
        assertTrue("authors_whitelist.txt: the file is empty" in result.second, result.second)
        assertEquals(0, count(root, "book"))
    }

    @Test
    fun `a new Sefaria book does not replace an Otzaria book of the same name`() = withFixture { root ->
        Files.writeString(root.resolve("otzaria/אוצריא/ספר בדיקה מוקדמת.txt"), "")
        val result = runImport(root, withFolder = true)
        assertTrue(result.first != 0, result.second)
        assertTrue("יש ספר של אוצריא בשם הזה" in result.second, result.second)
    }

    private fun <T> withFixture(action: (Path) -> T): T {
        val root = Files.createTempDirectory("fordb-early-check")
        try {
            val export = Files.createDirectories(root.resolve("export"))
            Files.createDirectories(export.resolve("schemas"))
            Files.writeString(export.resolve("schemas/EarlyCheck.json"), """
                {"heCategories":["תלמוד בבלי","אחרונים"],"categories":["Talmud"],
                 "schema":{"title":"EarlyCheck","heTitle":"ספר בדיקה מוקדמת","nodeType":"JaggedArrayNode",
                 "depth":1,"sectionNames":["Paragraph"],"addressTypes":["Integer"]}}
            """.trimIndent())
            val dir = Files.createDirectories(export.resolve("json/EarlyCheck"))
            Files.writeString(dir.resolve("merged.json"), """
                {"title":"EarlyCheck","heTitle":"ספר בדיקה מוקדמת","language":"he","text":["גוף"],"versions":[["מהדורה",""]]}
            """.trimIndent())
            Files.writeString(export.resolve("table_of_contents.json"), "[]")
            Files.writeString(
                Files.createDirectories(root.resolve("otzaria/אוצריא/תלמוד בבלי/אחרונים")).resolve("ספר אחר.txt"), "",
            )
            writeArchive(root.resolve("fordb.zip"))
            approveBooks(root, "ספר בדיקה מוקדמת")
            return action(root)
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }

    private fun writeArchive(target: Path, unlistedRows: String = "", partialRows: String = "") {
        val files = FOR_DB_CSV_FILES.values.associateWith { "" } + mapOf(
            "category_moves.csv" to "Source path,Destination parent path\n",
            "book_moves.csv" to "name,Source path,Destination path\n",
            CATEGORY_DESCRIPTIONS_FILE to "categoryPath,heShortDesc,heDesc,heShortDescNew,heDescNew\n" +
                "תלמוד בבלי/אחרונים/תבואות השדה,,,קצר,\n",
            BOOK_INFO_FILE to "bookName,authorName,generationName,subGenerationName,startYear,endYear\n",
            "all_metadata.json" to "[]\n",
            "sefaria_metadata_changes.csv" to "",
            BOOK_BANNERS_FILE to "\"id\",\"sourceName\",\"bookName\",\"text\"\n",
            BOOK_PROTECTION_FILE to "\"sourceName\",\"bookName\",\"level\"\n",
            UNLISTED_BOOKS_FILE to "name,Category path,search\n$unlistedRows",
            PARTIAL_BOOKS_FILE to "\"sourceName\",\"bookName\"\n$partialRows",
        )
        ZipOutputStream(Files.newOutputStream(target)).use { zip ->
            for ((name, text) in files) {
                zip.putNextEntry(ZipEntry("ForDB/$name"))
                zip.write(text.toByteArray(Charsets.UTF_8))
                zip.closeEntry()
            }
        }
    }

    private fun runImport(root: Path, withFolder: Boolean): Pair<Int, String> {
        val library = Files.createDirectories(root.resolve("otzaria/אוצריא/תלמוד בבלי/אחרונים"))
        if (withFolder) {
            Files.createDirectories(library.resolve("תבואות השדה"))
            Files.writeString(library.resolve("תבואות השדה/ספר ספרייה.txt"), "")
        }
        val archive = root.resolve("fordb.zip")
        val digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(archive))
            .joinToString("") { "%02x".format(it) }
        val urls = generateSequence(javaClass.classLoader) { it.parent }.filterIsInstance<URLClassLoader>()
            .flatMap { it.urLs.asSequence() }.filter { it.protocol == "file" }.map { Path.of(it.toURI()).toString() }
        val classpath = (urls + System.getProperty("java.class.path").split(java.io.File.pathSeparator).asSequence())
            .distinct().joinToString(java.io.File.pathSeparator)
        val log = root.resolve("import.log")
        val process = ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m",
            "--enable-native-access=ALL-UNNAMED", "-Dfile.encoding=UTF-8",
            "-DforDbArchive=$archive", "-DforDbSha256=$digest", "-DinMemoryDb=false",
            "-DsourceDir=${root.resolve("otzaria")}", "-DimageCacheDir=${root.resolve("images")}",
            "-DsefariaSelectionScript=${selectionScript(root)}",
            "-DimageEmbedReport=${root.resolve("images.json")}", "-DgeneratorReportDir=${root.resolve("reports")}",
            "-cp", classpath, "io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateSefariaSqliteKt",
            root.resolve("seforim.db").toString(), root.resolve("export").toString(),
        ).redirectErrorStream(true).redirectOutput(log.toFile()).start()
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor()
            error("import timed out: ${Files.readString(log)}")
        }
        return process.exitValue() to Files.readString(log)
    }

    private fun count(root: Path, table: String): Int =
        DriverManager.getConnection("jdbc:sqlite:${root.resolve("seforim.db")}").use { conn ->
            conn.createStatement().use { st -> st.executeQuery("SELECT COUNT(*) FROM $table").use { it.next(); it.getInt(1) } }
        }
}
