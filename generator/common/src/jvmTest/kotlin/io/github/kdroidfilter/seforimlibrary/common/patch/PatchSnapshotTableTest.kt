package io.github.kdroidfilter.seforimlibrary.common.patch

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * book_alias_rule, alt_toc_entry_number and book_partial ride deltas as whole-table migrations, outside the patch contract
 * and the logical hash, so appliers that do not know the table still take the patch.
 */
class PatchSnapshotTableTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    @Test
    fun `a table prev lacks ships whole and lands verbatim`() {
        val prev = db("prev.db", rules = null)
        val next = db("next.db", rules = RULES)
        val patch = newPath("patch.db")

        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)

        val migrations = migrationsOf(patch)
        assertEquals("""DROP TABLE IF EXISTS main."book_alias_rule"""", migrations.first())
        assertTrue(migrations.any { it.startsWith("CREATE TABLE book_alias_rule") }, "$migrations")
        assertEquals(RULES, rulesOf(applyTo(prev, patch)))
        // A client that already has the new rows (full download) converges too.
        assertEquals(RULES, rulesOf(applyTo(next, patch)))
    }

    @Test
    fun `a changed row replaces the table and an unchanged table ships nothing`() {
        val prev = db("prev.db", rules = RULES)
        val changed = RULES.dropLast(1) + "(12, 'section', 'יורה דעה', 'יוד')"
        val next = db("next.db", rules = changed)
        val patch = newPath("patch.db")

        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)
        assertEquals(changed, rulesOf(applyTo(prev, patch)))

        val same = newPath("same.db")
        PatchDbProducer().produce(prev, db("again.db", rules = RULES), same, fromVersion = 1, toVersion = 2)
        assertEquals(emptyList(), migrationsOf(same))
    }

    @Test
    fun `the table is not part of the logical hash`() {
        val without = db("without.db", rules = null)
        val with = db("with.db", rules = RULES)
        assertEquals(hash(without), hash(with))
    }

    @Test
    fun `snapshot tables stay outside every patch-table contract`() {
        for (version in 1..CURRENT_DB_SCHEMA_VERSION) {
            val inContract = patchTablesForSchemaVersion(version).map { it.name }.filter { it in SNAPSHOT_MIGRATION_TABLES }
            assertEquals(emptyList(), inContract, "schema $version")
        }
    }

    @Test
    fun `chapter numbers a prev lacks ship whole and land verbatim`() {
        val prev = db("prev.db", rules = null)
        val next = db("next.db", rules = null, numbers = NUMBERS)
        val patch = newPath("patch.db")

        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)

        val migrations = migrationsOf(patch)
        assertEquals("""DROP TABLE IF EXISTS main."alt_toc_entry_number"""", migrations.first())
        assertTrue(migrations.any { it.startsWith("CREATE TABLE alt_toc_entry_number") }, "$migrations")
        assertEquals(NUMBERS, numbersOf(applyTo(prev, patch)))
        assertEquals(NUMBERS, numbersOf(applyTo(next, patch)))
    }

    @Test
    fun `a changed chapter number replaces the table and unchanged numbers ship nothing`() {
        val prev = db("prev.db", rules = null, numbers = NUMBERS)
        val changed = NUMBERS.dropLast(1) + "(40, 4)"
        val patch = newPath("patch.db")

        PatchDbProducer().produce(prev, db("next.db", rules = null, numbers = changed), patch, fromVersion = 1, toVersion = 2)
        assertEquals(changed, numbersOf(applyTo(prev, patch)))

        val same = newPath("same.db")
        PatchDbProducer().produce(prev, db("again.db", rules = null, numbers = NUMBERS), same, fromVersion = 1, toVersion = 2)
        assertEquals(emptyList(), migrationsOf(same))
    }

    @Test
    fun `chapter numbers are not part of the logical hash`() {
        assertEquals(hash(db("without.db", rules = null)), hash(db("with.db", rules = null, numbers = NUMBERS)))
    }

    @Test
    fun `book_partial reaches a prev that lacks it, empty or with a mark on a book new in the same patch`() {
        val prev = booksDb("prev.db", books = listOf(1, 2), partial = null)

        val empty = partialRoundTrip(prev, booksDb("empty.db", books = listOf(1, 2), partial = emptyList()))
        assertEquals(
            listOf("""DROP TABLE IF EXISTS main."book_partial"""", BOOK_PARTIAL_DDL.replace("IF NOT EXISTS ", "")), empty,
        )

        val marked = partialRoundTrip(prev, booksDb("marked.db", books = listOf(1, 2, 3), partial = listOf(2, 3)))
        assertEquals("""INSERT INTO main."book_partial" ("bookId") VALUES (2),(3)""", marked.last())
    }

    @Test
    fun `a removed mark and a removed marked book leave no book_partial row, and unchanged marks ship nothing`() {
        val prev = booksDb("prev.db", books = listOf(1, 2, 3), partial = listOf(1, 3))
        partialRoundTrip(prev, booksDb("unmarked.db", books = listOf(1, 2, 3), partial = listOf(3)))
        partialRoundTrip(prev, booksDb("none.db", books = listOf(1, 2, 3), partial = emptyList()))
        partialRoundTrip(prev, booksDb("deleted.db", books = listOf(1, 2), partial = listOf(1)))
        assertEquals(
            emptyList(), partialRoundTrip(prev, booksDb("same.db", books = listOf(1, 2, 3, 4), partial = listOf(1, 3))),
        )
    }

    @Test
    fun `book_partial is not part of the logical hash and matches Database sq`() {
        assertEquals(hash(booksDb("without.db", listOf(1), null)), hash(booksDb("with.db", listOf(1), listOf(1))))

        val generated = newPath("generated.db")
        JdbcSqliteDriver("jdbc:sqlite:${generated.toAbsolutePath()}").use { SeforimDb.Schema.create(it) }
        val ddl = strings(generated, "SELECT sql FROM sqlite_master WHERE name = 'book_partial'").single()
        assertEquals(normalized(BOOK_PARTIAL_DDL.replace("IF NOT EXISTS ", "")), normalized(ddl))
    }

    private fun normalized(sql: String) = sql.replace(Regex("\\s+"), " ")

    /** Applies prev -> next to a copy of prev with enforced FKs, compares the marks, and returns the migrations. */
    private fun partialRoundTrip(prev: Path, next: Path): List<String> {
        val patch = newPath("patch.db")
        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)
        val target = tmp.newFolder().toPath().resolve("target.db")
        Files.copy(prev, target)
        DriverManager.getConnection("jdbc:sqlite:${target.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { it.execute("PRAGMA foreign_keys = ON") }
            PatchApplier().apply(
                conn, patch, expectedToContentHash = hash(next), expectedToSchemaVersion = CURRENT_DB_SCHEMA_VERSION,
            )
        }
        val marks = "SELECT bookId FROM book_partial ORDER BY bookId"
        assertEquals(strings(next, marks), strings(target, marks))
        assertEquals(emptyList(), strings(target, "SELECT \"table\" FROM pragma_foreign_key_check"))
        return migrationsOf(patch)
    }

    /** [partial] = null is a DB released before the table existed. */
    private fun booksDb(name: String, books: List<Int>, partial: List<Int>?): Path {
        val path = newPath(name)
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE book (id INTEGER PRIMARY KEY NOT NULL, title TEXT NOT NULL)")
                for (id in books) st.execute("INSERT INTO book VALUES ($id, 'ספר $id')")
                if (partial != null) st.execute(BOOK_PARTIAL_DDL)
                for (id in partial.orEmpty()) st.execute("INSERT INTO book_partial VALUES ($id)")
            }
        }
        return path
    }

    private fun strings(path: Path, sql: String): List<String> =
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
            }
        }

    private fun db(name: String, rules: List<String>?, numbers: List<String>? = null): Path {
        val path = newPath(name)
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.executeUpdate(CATEGORY_DDL)
                st.executeUpdate(CATEGORY_SEED)
                if (rules != null) {
                    st.executeUpdate(RULE_DDL)
                    st.executeUpdate("INSERT INTO book_alias_rule(id, kind, pattern, replacement) VALUES " + rules.joinToString(","))
                }
                if (numbers != null) {
                    st.executeUpdate(NUMBER_DDL)
                    st.executeUpdate("INSERT INTO alt_toc_entry_number(altTocEntryId, number) VALUES " + numbers.joinToString(","))
                }
            }
        }
        return path
    }

    private fun numbersOf(path: Path): List<String> =
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT altTocEntryId, number FROM alt_toc_entry_number ORDER BY altTocEntryId").use { rs ->
                    buildList { while (rs.next()) add("(${rs.getLong(1)}, ${rs.getInt(2)})") }
                }
            }
        }

    private fun applyTo(base: Path, patch: Path): Path {
        val target = tmp.newFolder().toPath().resolve("target.db")
        Files.copy(base, target)
        DriverManager.getConnection("jdbc:sqlite:${target.toAbsolutePath()}").use { PatchApplier().apply(it, patch) }
        return target
    }

    /** The rows as the VALUES tuples [db] takes, so a round trip compares directly. */
    private fun rulesOf(path: Path): List<String> =
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT id, kind, pattern, replacement FROM book_alias_rule ORDER BY id").use { rs ->
                    buildList {
                        while (rs.next()) add("(${rs.getLong(1)}, '${rs.getString(2)}', '${rs.getString(3)}', '${rs.getString(4)}')")
                    }
                }
            }
        }

    private fun migrationsOf(patch: Path): List<String> =
        DriverManager.getConnection("jdbc:sqlite:${patch.toAbsolutePath()}").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT sql FROM migrations ORDER BY version ASC").use { rs ->
                    buildList { while (rs.next()) add(rs.getString(1)) }
                }
            }
        }

    private fun hash(path: Path): String =
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use {
            LogicalContentHasher.forSchemaVersion(CURRENT_DB_SCHEMA_VERSION).compute(it)
        }

    private fun newPath(name: String): Path = tmp.newFolder().toPath().resolve(name)

    private companion object {
        val RULES = listOf(
            "(3, 'collective', 'שולחן ערוך', 'שוע')",
            "(7, 'novellae_prefix', 'חידושי', '')",
            "(12, 'section', 'אורח חיים', 'אוח')",
        )

        val RULE_DDL =
            """
            CREATE TABLE book_alias_rule (
                id INTEGER PRIMARY KEY NOT NULL,
                kind TEXT NOT NULL,
                pattern TEXT NOT NULL,
                replacement TEXT NOT NULL DEFAULT ''
            )
            """.trimIndent()

        val NUMBERS = listOf("(10, 1)", "(25, 2)", "(40, 3)")

        val NUMBER_DDL =
            """
            CREATE TABLE alt_toc_entry_number (
                altTocEntryId INTEGER PRIMARY KEY NOT NULL,
                number INTEGER NOT NULL
            )
            """.trimIndent()

        val CATEGORY_DDL =
            """
            CREATE TABLE category (
                id INTEGER PRIMARY KEY NOT NULL,
                parentId INTEGER,
                title TEXT NOT NULL,
                level INTEGER NOT NULL DEFAULT 0,
                orderIndex INTEGER NOT NULL DEFAULT 999
            )
            """.trimIndent()

        const val CATEGORY_SEED =
            "INSERT INTO category(id, parentId, title, level, orderIndex) VALUES (1, NULL, 'Tanakh', 0, 1)"
    }
}
