@file:OptIn(kotlinx.serialization.ExperimentalSerializationApi::class)

package io.github.kdroidfilter.seforimlibrary.core.models

import kotlinx.serialization.protobuf.ProtoBuf
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class CatalogLeadsShelfTest {
    @Test
    fun shelfLeaderSurvivesTheSerializedCatalogAndModelConversion() {
        val book = CatalogBook(id = 1, title = "ספר יסוד", categoryId = 2, leadsShelf = true, unlisted = 2)
        val encoded = ProtoBuf.encodeToByteArray(CatalogBook.serializer(), book)
        val decoded = ProtoBuf.decodeFromByteArray(CatalogBook.serializer(), encoded)
        assertTrue(decoded.toBook().leadsShelf)
        assertEquals(2, decoded.toBook().unlisted)
    }

    @Test
    fun catalogWithoutTheNewFieldKeepsTheOldDefault() {
        // Fields 1 (id), 2 (title) and 3 (categoryId) from the previous protobuf contract.
        val oldBook = byteArrayOf(8, 1, 18, 1, 65, 24, 2)
        val decoded = ProtoBuf.decodeFromByteArray(CatalogBook.serializer(), oldBook).toBook()
        assertFalse(decoded.leadsShelf)
        assertEquals(0, decoded.unlisted)
    }
}
