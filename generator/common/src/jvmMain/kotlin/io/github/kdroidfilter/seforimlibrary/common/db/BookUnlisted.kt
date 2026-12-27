package io.github.kdroidfilter.seforimlibrary.common.db

/**
 * Schema 8 `book.unlisted`: a book the app keeps out of the library tree and the reference finder,
 * while commentaries, links and fixed pages still use it.
 */
object BookUnlisted : BookIntColumn("unlisted") {
    /** Still in the full-text search results. */
    const val SEARCHABLE: Int = 1

    /** Out of the full-text search results too; the index still holds the book. */
    const val NOT_SEARCHABLE: Int = 2
}
