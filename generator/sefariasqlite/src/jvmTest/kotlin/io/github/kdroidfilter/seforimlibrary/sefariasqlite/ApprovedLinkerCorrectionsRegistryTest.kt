package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.nio.file.Files
import java.security.MessageDigest
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith

class ApprovedLinkerCorrectionsRegistryTest {
    private val json = Json { encodeDefaults = true }
    private val rule = ApprovedLinkerCorrection(
        id = "synthetic-4614",
        source = ApprovedLinkerCorrectionSource(
            book_key = ArtifactBookKey("MoreBooks", "מקור"), line_index = 12,
            source_hash = "0123456789abcdef", start = 4, end = 12, offset_basis = "linker_raw_utf16",
            source_ref = "מקור, א", context_ref = "מקור, א",
        ),
        expected_target_ref = "Berakhot 2a", replacement_target_ref = "Berakhot 2a:3",
        provenance = ApprovedLinkerCorrectionProvenance(
            "https://github.com/Otzaria/otzaria/issues/4614", "fixture-reviewer", "Synthetic registry fixture.",
        ),
    )

    private fun text(rules: List<ApprovedLinkerCorrection> = listOf(rule), version: Int = 1): String =
        json.encodeToString(ApprovedLinkerCorrectionRegistry(version, rules))

    private fun read(bytes: ByteArray): LoadedLinkerCorrections {
        val path = Files.createTempFile("approved-corrections", ".json")
        return try {
            Files.write(path, bytes)
            loadApprovedLinkerCorrections(path.toString(), sha256(bytes))
        } finally { Files.deleteIfExists(path) }
    }

    private fun read(text: String): LoadedLinkerCorrections = read(text.toByteArray(Charsets.UTF_8))

    @Test
    fun knownSchemaRoundTripsWithOptionalSemanticContextAndExactDigest() {
        val bytes = text().toByteArray(Charsets.UTF_8)
        val loaded = read(bytes)
        assertEquals(listOf(rule), loaded.registry.corrections)
        assertEquals(sha256(bytes), loaded.sha256)
        assertEquals(listOf(rule.copy(source = rule.source.copy(source_ref = null, context_ref = null))),
            read(text(listOf(rule.copy(source = rule.source.copy(source_ref = null, context_ref = null))))).registry.corrections)
    }

    @Test
    fun externalRegistryRequiresItsOwnExactSha256Pin() {
        val path = Files.createTempFile("approved-corrections", ".json")
        try {
            Files.writeString(path, text())
            assertFailsWith<IllegalArgumentException> { loadApprovedLinkerCorrections(path.toString()) }
            for (digest in listOf("0".repeat(64), "not-a-digest", "F".repeat(64))) {
                assertFailsWith<IllegalArgumentException> { loadApprovedLinkerCorrections(path.toString(), digest) }
            }
            val expected = sha256(Files.readAllBytes(path))
            Files.writeString(path, text() + "\n")
            assertFailsWith<IllegalArgumentException> { loadApprovedLinkerCorrections(path.toString(), expected) }
        } finally { Files.deleteIfExists(path) }
    }

    @Test
    fun duplicateIdsAndEveryLevelOfDuplicateJsonKeysAreRejected() {
        assertFails { read(text(listOf(rule, rule))) }
        for (value in listOf(
            text().replace("\"schema_version\":1", "\"schema_version\":1,\"schema_version\":1"),
            text().replace("\"id\":\"synthetic-4614\"", "\"id\":\"synthetic-4614\",\"id\":\"another\""),
            text().replace("\"start\":4", "\"start\":4,\"start\":8"),
            text().replace("\"source_name\":\"MoreBooks\"", "\"source_name\":\"MoreBooks\",\"source_name\":\"Sefaria\""),
            text().replace("\"approved_by\":\"fixture-reviewer\"", "\"approved_by\":\"fixture-reviewer\",\"approved_by\":\"someone\""),
        )) assertFails("duplicate keys must not be last-wins") { read(value) }
    }

    @Test
    fun unknownFieldsTypesVersionsAndMalformedJsonCannotBecomeAnEmptyRegistry() {
        for (value in listOf(
            "{}", "[]", "null", text(version = 2),
            text().replace("\"schema_version\":1", "\"schema_version\":true"),
            text().replace("\"schema_version\":1", "\"schema_version\":1,\"unknown\":true"),
            text().replace("\"start\":4", "\"start\":4,\"visible_start\":4"),
            text().replace("\"line_index\":12", "\"line_index\":1.5"),
            text().replace("\"line_index\":12", "\"line_index\":2147483648"),
            text().replace("\"source_hash\":\"0123456789abcdef\"", "\"source_hash\":null"),
            text() + "\n{}", text().dropLast(1),
            text().replace("Synthetic registry fixture.", "Synthetic\nregistry fixture."),
        )) assertFails("invalid registry: " + value.take(100)) { read(value) }
        assertFails { read(byteArrayOf(0xc3.toByte(), 0x28)) }
    }

    @Test
    fun selectorsRejectUiCoordinatesInvalidHashesEmptyRefsAndReversedBounds() {
        val badSources = listOf(
            rule.source.copy(offset_basis = "visible_utf16"),
            rule.source.copy(source_hash = "0123456789ABCDEF"),
            rule.source.copy(source_hash = "0123456789abcdef0123456789abcdef"),
            rule.source.copy(line_index = -1), rule.source.copy(start = -1),
            rule.source.copy(end = rule.source.start), rule.source.copy(end = 0),
            rule.source.copy(source_ref = ""), rule.source.copy(context_ref = " מקור"),
            rule.source.copy(source_ref = "מקור\nא"),
            rule.source.copy(book_key = ArtifactBookKey("", "מקור")),
            rule.source.copy(book_key = ArtifactBookKey("MoreBooks", "מקור ")),
        )
        for (source in badSources) assertFails { read(text(listOf(rule.copy(source = source)))) }
    }

    @Test
    fun targetAndApprovalMetadataAreRequiredAndCannotEmbedCredentials() {
        val badRules = listOf(
            rule.copy(id = ""), rule.copy(id = "correction with spaces"), rule.copy(id = "a".repeat(101)),
            rule.copy(expected_target_ref = ""), rule.copy(replacement_target_ref = "Berakhot 2a "),
            rule.copy(replacement_target_ref = rule.expected_target_ref),
            rule.copy(provenance = rule.provenance.copy(report_url = "http://github.com/Otzaria/otzaria/issues/4614")),
            rule.copy(provenance = rule.provenance.copy(report_url = "https://user:secret@github.com/example")),
            rule.copy(provenance = rule.provenance.copy(approved_by = "")),
            rule.copy(provenance = rule.provenance.copy(approved_by = "@reviewer")),
            rule.copy(provenance = rule.provenance.copy(reason = "")),
            rule.copy(provenance = rule.provenance.copy(reason = "a".repeat(4001))),
        )
        for (correction in badRules) assertFails { read(text(listOf(correction))) }
    }

    @Test
    fun embeddedRegistryIsVersionedPinnedInput() {
        val loaded = loadApprovedLinkerCorrections()
        assertEquals(1, loaded.registry.schema_version)
        assertEquals(loaded, loadApprovedLinkerCorrections(expectedSha256 = loaded.sha256))
        assertFailsWith<IllegalArgumentException> { loadApprovedLinkerCorrections(expectedSha256 = "0".repeat(64)) }
    }

    private fun sha256(bytes: ByteArray): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
