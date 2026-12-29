package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Otzaria/otzaria-library#1589: the Daf structure of the Zohar puts סימנים ו-ח of the
 * third volume's addenda on 301a, so דף שב is missing from the page list. The export's
 * own Vilna page markers put ו on 301b and ח on 302a (its second ref on 302b).
 */
class SefariaZoharAddendaDafTest {

    private val logger = Logger.withTag("SefariaZoharAddendaDafTest")

    private fun node(wholeRef: String, heTitle: String, offset: Int, refs: Int = 1) = AltNodePayload(
        title = null, heTitle = heTitle, wholeRef = wholeRef, refs = List(refs) { wholeRef },
        addressTypes = listOf("Talmud"), childLabel = null, addresses = emptyList(), skippedAddresses = emptyList(),
        startingAddress = null, offset = offset, children = emptyList(),
    )

    // As the 2026-12-17 export ships them (refs abridged).
    private val addenda = AltNodePayload(
        title = "Addenda", heTitle = "תוספות", wholeRef = null, refs = emptyList(), addressTypes = emptyList(),
        childLabel = null, addresses = emptyList(), skippedAddresses = emptyList(), startingAddress = null,
        offset = null,
        children = listOf(
            node("Zohar, Addenda, Volume III 5:23-27", "סימן ה", 600),
            node("Zohar, Addenda, Volume III 6:28-32", "סימן ו", 600),
            node("Zohar, Addenda, Volume III 7:33-40", "סימן ז", 600),
            node("Zohar, Addenda, Volume III 8:41-74", "סימן ח", 600, refs = 2),
            node("Zohar, Addenda, Volume III 9:75-77", "סימן ט", 604),
        ),
    )
    private val daf = AltStructurePayload(key = "Daf", title = "Zohar", heTitle = "ספר הזהר", nodes = listOf(addenda))

    /** The amudim the builder labels for a node: offset + 1 + index, 601 = 301a. */
    private fun amudim(node: AltNodePayload) = node.refs.indices.map { i ->
        val value = node.offset!! + 1 + i
        "${(value + 1) / 2}${if (value % 2 == 1) 'a' else 'b'}"
    }

    @Test
    fun addendaOfTheThirdVolumeFollowTheVilnaMarkers() {
        val fixed = SefariaAltNodeNameFixes.apply("Zohar", listOf(daf), logger).single()
        assertEquals(
            listOf(listOf("301a"), listOf("301b"), listOf("301b"), listOf("302a", "302b"), listOf("303a")),
            fixed.nodes.single().children.map(::amudim),
        )
        // Names are not touched by an address fix.
        assertEquals(addenda.children.map { it.heTitle }, fixed.nodes.single().children.map { it.heTitle })
    }

    @Test
    fun aCorrectedExportIsLeftAsItIs() {
        val upstream = daf.copy(nodes = listOf(addenda.copy(children = addenda.children.map {
            when (it.heTitle) {
                "סימן ו", "סימן ז" -> it.copy(offset = 601)
                "סימן ח" -> it.copy(offset = 602)
                else -> it
            }
        })))
        assertEquals(listOf(upstream), SefariaAltNodeNameFixes.apply("Zohar", listOf(upstream), logger))
    }

    @Test
    fun otherStructuresOfTheZoharAreUntouched() {
        val essay = daf.copy(key = "Essay")
        assertEquals(listOf(essay), SefariaAltNodeNameFixes.apply("Zohar", listOf(essay), logger))
    }
}
