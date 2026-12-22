package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.db.QueryResult
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** The link table is filled without its secondary indexes, which come back exactly as the schema has them. */
class SefariaLinkIndexesTest {
    @Test
    fun linkIndexesAreBuiltAfterTheRowsAsTheSchemaDefinesThem() = fixture(fail = false)

    @Test
    fun aFailedConsumerRestoresEveryIndexBeforeReturning() = fixture(fail = true)

    private fun fixture(fail: Boolean) = runBlocking {
        val linksDir = Files.createTempDirectory("seforim-link-indexes")
        Files.writeString(
            linksDir.resolve("links0.csv"),
            """
            |Citation 1,Citation 2,Conection Type
            |"Rashi on Genesis 1:1:1","Genesis 1:1","Commentary"
            """.trimMargin(),
        )
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        fun linkIndexes(): List<String> = driver.executeQuery(
            null, "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'link' ORDER BY rowid",
            { c -> QueryResult.Value(buildList { while (c.next().value) add(c.getString(0)!!) }) }, 0,
        ).value
        driver.execute(null, "CREATE INDEX \"a quoted index\" ON link(targetLineId)", 0)
        val schemaIndexes = linkIndexes()
        val refs = listOf(
            RefEntry("Genesis 1:1", "בראשית א, א", "Genesis", 1),
            RefEntry("Rashi on Genesis 1:1:1", "", "Rashi on Genesis", 1),
        )
        val duringLoad = mutableListOf<String>()
        try {
            suspend fun import() = SefariaLinksImporter(
                repo, IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo), Logger.withTag("SefariaLinkIndexesTest"),
            ).processLinksInParallel(
                linksDir = linksDir,
                refsByCanonical = refs.groupBy { canonicalCitation(it.ref) },
                refsByBase = refs.associateBy { canonicalBase(it.ref) },
                lineKeyToId = mapOf("Genesis" to 0 to 1L, "Rashi on Genesis" to 0 to 10L),
                lineIdToBookId = mapOf(1L to 1L, 10L to 2L),
                bookMetaById = emptyMap(),
                onLinkStored = {
                    duringLoad += linkIndexes()
                    if (fail) error("injected consumer failure")
                },
            )
            if (fail) assertFailsWith<IllegalStateException> { import() } else import()
            assertEquals(if (fail) 0L else 1L, repo.countLinks())
            assertEquals(emptyList(), duringLoad)
            assertEquals(schemaIndexes, linkIndexes())
        } finally {
            repo.close()
            linksDir.toFile().deleteRecursively()
        }
    }
}
