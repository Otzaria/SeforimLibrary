package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.fordb.renameBookTitlesInDatabase
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails

class RenamedBookAcronymsTest {
    private val logger = Logger.withTag("RenamedBookAcronymsTest")

    @Test
    fun missingAcronymizerRollsBackTheTitleAndDoesNotCreateASourceFile() = fixture { root, db ->
        val missing = root.resolve("missing.db")
        assertFails { rename(db, missing) }
        assertEquals(false, Files.exists(missing))
        assertEquals(listOf("Old" to "old alias"), rows(db))
    }

    @Test
    fun unreadableAcronymizerRollsBackTheTitleAndPreservesExistingTerms() = fixture { root, db ->
        val source = root.resolve("unreadable.db")
        DriverManager.getConnection("jdbc:sqlite:$source").use { conn ->
            conn.createStatement().use { it.execute("CREATE TABLE unrelated(id INTEGER)") }
        }
        assertFails { rename(db, source) }
        assertEquals(listOf("Old" to "old alias"), rows(db))
    }

    @Test
    fun aCuratedEntryThatNormalizesToNoTermsStillOverridesTheOldTerms() = fixture { root, db ->
        val source = root.resolve("acronymizer.db")
        DriverManager.getConnection("jdbc:sqlite:$source").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE Books(id INTEGER PRIMARY KEY, title TEXT)")
                st.execute("CREATE TABLE Acronyms(id INTEGER PRIMARY KEY, acronym TEXT)")
                st.execute("CREATE TABLE BookAcronyms(book_id INTEGER, acronym_id INTEGER)")
                st.execute("INSERT INTO Books VALUES(1,'New')")
                st.execute("INSERT INTO Acronyms VALUES(1,'New')")
                st.execute("INSERT INTO BookAcronyms VALUES(1,1)")
            }
        }
        rename(db, source)
        assertEquals(listOf("New" to null), rows(db))
    }

    private fun rename(db: Path, source: Path) = renameBookTitlesInDatabase(db, listOf("Old" to "New"), logger) { conn, ids ->
        reconcileRenamedBookAcronyms(conn, ids, source)
    }

    private fun rows(db: Path): List<Pair<String, String?>> = DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
        conn.createStatement().use { st ->
            st.executeQuery("SELECT b.title,a.term FROM book b LEFT JOIN book_acronym a ON a.bookId=b.id").use { rs ->
                buildList { while (rs.next()) add(rs.getString(1) to rs.getString(2)) }
            }
        }
    }

    private fun fixture(action: (Path, Path) -> Unit) {
        val root = Files.createTempDirectory("renamed-book-acronyms")
        try {
            val db = root.resolve("candidate.db")
            DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE book(id INTEGER PRIMARY KEY, title TEXT NOT NULL)")
                    st.execute("CREATE TABLE book_acronym(bookId INTEGER NOT NULL,term TEXT NOT NULL,PRIMARY KEY(bookId,term))")
                    st.execute("INSERT INTO book VALUES(1,'Old')")
                    st.execute("INSERT INTO book_acronym VALUES(1,'old alias')")
                }
            }
            action(root, db)
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }
}
