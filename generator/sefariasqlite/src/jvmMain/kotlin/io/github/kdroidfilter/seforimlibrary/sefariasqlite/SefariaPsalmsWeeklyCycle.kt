package io.github.kdroidfilter.seforimlibrary.sefariasqlite

internal object SefariaPsalmsWeeklyCycle {
    private const val KEY = "7 Day Cycle"

    // https://aneinu.com/archives/ufaq/do-tehillim-follow-a-specific-schedule-corresponding-to-the-days-of-the-week
    private val chapters = listOf(1..29, 30..50, 51..72, 73..89, 90..106, 107..119, 120..150)
    private val labels = listOf("יום ראשון", "יום שני", "יום שלישי", "יום רביעי", "יום חמישי", "יום שישי", "יום שבת")

    fun complete(enTitle: String, structures: List<AltStructurePayload>): List<AltStructurePayload> {
        if (enTitle != "Psalms" || structures.any { it.key == KEY }) return structures
        return structures + AltStructurePayload(
            key = KEY,
            title = "By day of the week",
            heTitle = "לפי ימי השבוע",
            nodes = chapters.mapIndexed { index, range ->
                AltNodePayload(
                    title = "Day ${index + 1}",
                    heTitle = labels[index],
                    wholeRef = "Psalms ${range.first}-${range.last}",
                    refs = emptyList(),
                    addressTypes = emptyList(),
                    childLabel = null,
                    addresses = emptyList(),
                    skippedAddresses = emptyList(),
                    startingAddress = null,
                    offset = null,
                    children = emptyList(),
                )
            },
        )
    }
}
