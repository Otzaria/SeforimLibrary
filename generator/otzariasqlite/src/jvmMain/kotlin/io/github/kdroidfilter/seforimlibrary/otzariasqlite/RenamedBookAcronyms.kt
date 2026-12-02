package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager

/**
 * Reconciles renamed books against their final display titles before the candidate
 * is published. Current-title Acronymizer terms take precedence; when none exist,
 * retain the terms already imported through the verified canonical source identity.
 * Both paths remove a term equal to the final title using the usual normalization.
 * The caller owns the transaction, so a source/read/write failure also rolls back
 * its title changes. The source is opened read-only and is never created implicitly.
 */
internal fun reconcileRenamedBookAcronyms(
    conn: Connection,
    renamedBookIds: Set<Long>,
    acronymDbPath: Path,
) {
    check(!conn.autoCommit) { "Renamed-book acronyms require the title transaction" }
    check(Files.isRegularFile(acronymDbPath)) { "Acronymizer DB not found at $acronymDbPath" }
    DriverManager.getConnection("jdbc:sqlite:${acronymDbPath.toAbsolutePath().toUri()}?mode=ro").use { source ->
        val lookup = AcronymizerLookup(source)
        for (bookId in renamedBookIds) {
            val title = conn.prepareStatement("SELECT title FROM book WHERE id = ?").use { query ->
                query.setLong(1, bookId)
                query.executeQuery().use { rows ->
                    check(rows.next()) { "Renamed book $bookId is missing" }
                    rows.getString(1)
                }
            }
            val previous = conn.prepareStatement("SELECT term FROM book_acronym WHERE bookId = ? ORDER BY term").use { query ->
                query.setLong(1, bookId)
                query.executeQuery().use { rows -> buildList { while (rows.next()) add(rows.getString(1)) } }
            }
            val curated = lookup.rawTerms(title)
            val terms = AcronymizerLookup.clean(curated.ifEmpty { previous }, title)
            if (previous.toSet() == terms.toSet()) continue
            conn.prepareStatement("DELETE FROM book_acronym WHERE bookId = ?").use { delete ->
                delete.setLong(1, bookId)
                delete.executeUpdate()
            }
            conn.prepareStatement("INSERT INTO book_acronym(bookId, term) VALUES (?, ?)").use { insert ->
                for (term in terms) {
                    insert.setLong(1, bookId)
                    insert.setString(2, term)
                    insert.addBatch()
                }
                insert.executeBatch()
            }
        }
    }
}
