package io.github.kdroidfilter.seforimlibrary.common.db

/**
 * Schema 8 `book.leadsShelf`: 1 when the app lists the book before the subcategories of its
 * category, e.g. "חובות הלבבות" before its "מפרשים" folder (Otzaria/otzaria#6232).
 */
object BookLeadsShelf : BookIntColumn("leadsShelf")
