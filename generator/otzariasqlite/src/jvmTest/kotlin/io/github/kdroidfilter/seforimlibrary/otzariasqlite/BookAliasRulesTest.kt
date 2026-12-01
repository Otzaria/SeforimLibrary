package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.BookAliasRule
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals

/** The Acronymizer's AliasRules reach book_alias_rule verbatim, with their ids. */
class BookAliasRulesTest {

    private val rules = listOf(
        BookAliasRule(3, "collective", "שולחן ערוך", "שוע"),
        BookAliasRule(7, "section", "אורח חיים", "אוח"),
        BookAliasRule(12, "novellae_prefix", "חידושי", ""),
        // A kind this build does not know is copied like any other.
        BookAliasRule(40, "future_kind", "א", "ב"),
    )

    @Test
    fun rulesAreCopiedVerbatimWithTheirIds() {
        assertEquals(rules, build(acronymizer(rules)))
    }

    @Test
    fun aBuildReplacesTheRulesOfThePreviousOne() {
        val stale = listOf(BookAliasRule(99, "collective", "ישן", "יש"))
        assertEquals(rules, build(acronymizer(rules), seed = stale))
    }

    @Test
    fun anAcronymizerWithoutAliasRulesLeavesTheTableEmpty() {
        assertEquals(emptyList(), build(acronymizer(rules = null), seed = rules))
    }

    private fun build(acronyms: Path, seed: List<BookAliasRule> = emptyList()): List<BookAliasRule> = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        try {
            repo.replaceBookAliasRules(seed)
            val root = Files.createTempDirectory("otzaria-alias-rules")
            val dir = Files.createDirectories(root.resolve("אוצריא").resolve("חסידות"))
            Files.writeString(dir.resolve("ספר.txt"), "<h1>ספר</h1>\nשורה")
            writeFilesManifest(root)
            DatabaseGenerator(
                sourceDirectory = root,
                repository = repo,
                acronymDbPath = acronyms.toString(),
                allocator = InMemoryIdAllocator.load(path = null),
                buildVersion = 1,
            ).generateLinesOnly()
            repo.getBookAliasRules()
        } finally {
            repo.close()
        }
    }

    /** An Acronymizer DB; [rules] null is a release from before the AliasRules table. */
    private fun acronymizer(rules: List<BookAliasRule>?): Path {
        val path = Files.createTempDirectory("acronymizer").resolve("acronymizer.db")
        DriverManager.getConnection("jdbc:sqlite:$path").use { c ->
            c.createStatement().use { st ->
                st.executeUpdate("CREATE TABLE Books (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL UNIQUE)")
                st.executeUpdate("CREATE TABLE Acronyms (id INTEGER PRIMARY KEY AUTOINCREMENT, acronym TEXT NOT NULL UNIQUE)")
                st.executeUpdate("CREATE TABLE BookAcronyms (book_id INTEGER NOT NULL, acronym_id INTEGER NOT NULL)")
                if (rules != null) {
                    st.executeUpdate(
                        "CREATE TABLE AliasRules (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, " +
                            "pattern TEXT NOT NULL, replacement TEXT NOT NULL DEFAULT '', UNIQUE(kind, pattern, replacement))",
                    )
                }
            }
            for (r in rules.orEmpty()) {
                c.prepareStatement("INSERT INTO AliasRules(id, kind, pattern, replacement) VALUES (?, ?, ?, ?)").use {
                    it.setLong(1, r.id); it.setString(2, r.kind); it.setString(3, r.pattern); it.setString(4, r.replacement)
                    it.executeUpdate()
                }
            }
        }
        return path
    }
}
