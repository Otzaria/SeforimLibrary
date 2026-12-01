package io.github.kdroidfilter.seforimlibrary.core.models

import kotlinx.serialization.Serializable

/**
 * A general rule that derives book aliases from titles, copied verbatim from the
 * SeforimAcronymizer `AliasRules` table (same id). Readers ignore an unknown [kind].
 *
 * @property id The id in the Acronymizer
 * @property kind The rule family, e.g. `collective`, `section`, `novellae_prefix`
 * @property pattern The normalized text the rule matches
 * @property replacement The normalized text it produces; empty when the kind needs none
 */
@Serializable
data class BookAliasRule(
    val id: Long,
    val kind: String,
    val pattern: String,
    val replacement: String = "",
)
