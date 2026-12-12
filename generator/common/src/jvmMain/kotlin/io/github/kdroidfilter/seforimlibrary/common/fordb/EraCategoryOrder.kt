package io.github.kdroidfilter.seforimlibrary.common.fordb

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager

/** Eras in reading order; a category titled like one of these is placed by its era among its siblings. */
internal val ERA_CATEGORY_TITLES: List<String> = listOf("גאונים", "ראשונים", "אחרונים", "מחברי זמננו")

/** `category.orderIndex` of a category nobody ordered (the schema default). */
internal const val UNORDERED_CATEGORY = 999

internal data class EraCategory(val id: Long, val title: String, val orderIndex: Int)

/**
 * New `orderIndex` values that put the unordered era categories among [siblings] in era order.
 *
 * Sefaria orders its own categories, but an era folder created by book_moves.csv or by an
 * Otzaria folder keeps the default 999 and sorts after every ordered sibling. Each unordered
 * era is slotted right next to its ordered era neighbours; ordered ones are never touched.
 * Returns nothing for an era that has no ordered era sibling to anchor on, or no free
 * integer between its neighbours.
 */
internal fun planEraCategoryOrder(siblings: List<EraCategory>): Map<Long, Int> {
    val eras = siblings
        .filter { it.title in ERA_CATEGORY_TITLES }
        .sortedBy { ERA_CATEGORY_TITLES.indexOf(it.title) }
    if (eras.size < 2 || eras.none { it.orderIndex != UNORDERED_CATEGORY }) return emptyMap()

    val plan = mutableMapOf<Long, Int>()
    var index = 0
    var previousOrder: Int? = null
    while (index < eras.size) {
        val era = eras[index]
        if (era.orderIndex != UNORDERED_CATEGORY) {
            previousOrder = era.orderIndex
            index++
            continue
        }
        val runEnd = (index until eras.size).firstOrNull { eras[it].orderIndex != UNORDERED_CATEGORY } ?: eras.size
        val run = eras.subList(index, runEnd)
        val nextOrder = eras.getOrNull(runEnd)?.orderIndex
        val first = if (nextOrder != null) nextOrder - run.size else previousOrder!! + 1
        val fits = (previousOrder == null || first > previousOrder) && first >= 0
        if (fits) {
            run.forEachIndexed { offset, member -> plan[member.id] = first + offset }
            previousOrder = first + run.size - 1
        }
        index = runEnd
    }
    return plan
}

/**
 * Orders the era categories (גאונים, ראשונים, אחרונים, מחברי זמננו) of every parent in [conn]
 * by era. Returns the number of categories changed. Idempotent.
 */
internal fun normalizeEraCategoryOrder(conn: Connection, logger: Logger): Int {
    val placeholders = ERA_CATEGORY_TITLES.joinToString(",") { "?" }
    val byParent = conn.prepareStatement(
        "SELECT id, parentId, title, orderIndex FROM category WHERE parentId IS NOT NULL AND title IN ($placeholders)",
    ).use { stmt ->
        ERA_CATEGORY_TITLES.forEachIndexed { i, title -> stmt.setString(i + 1, title) }
        stmt.executeQuery().use { rs ->
            buildMap<Long, MutableList<EraCategory>> {
                while (rs.next()) {
                    getOrPut(rs.getLong(2)) { mutableListOf() }
                        .add(EraCategory(rs.getLong(1), rs.getString(3), rs.getInt(4)))
                }
            }
        }
    }
    var changed = 0
    conn.prepareStatement("UPDATE category SET orderIndex = ? WHERE id = ?").use { update ->
        for ((parentId, siblings) in byParent) {
            val plan = planEraCategoryOrder(siblings)
            for ((id, order) in plan) {
                update.setInt(1, order)
                update.setLong(2, id)
                changed += update.executeUpdate()
            }
            if (siblings.size >= 2 && siblings.any { it.orderIndex == UNORDERED_CATEGORY && it.id !in plan }) {
                logger.w { "Era categories under category $parentId were left unordered" }
            }
        }
    }
    return changed
}

/** [normalizeEraCategoryOrder] on a finished database candidate, in one transaction. */
fun normalizeEraCategoryOrderInDatabase(database: Path, logger: Logger): Int {
    check(Files.isRegularFile(database)) { "Era category order candidate does not exist: $database" }
    return DriverManager.getConnection("jdbc:sqlite:$database").use { conn ->
        conn.autoCommit = false
        try {
            val changed = normalizeEraCategoryOrder(conn, logger)
            conn.commit()
            logger.i { "Era categories ordered: $changed" }
            changed
        } catch (failure: Throwable) {
            runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
            throw failure
        }
    }
}
