# Issue 5272: one reviewed Mekhilta paragraph

This fixture preserves the complete original paragraph at `text[""][13][22]` (14:23), including the reported misspelling. It is not the corrected expectation.

Source: [Sefaria/Sefaria-Export-Archive at 3f1013631fdfe452e953a93a2c5f921319e394ed](https://github.com/Sefaria/Sefaria-Export-Archive/tree/3f1013631fdfe452e953a93a2c5f921319e394ed).
- Text file: `json/Midrash/Halakhah/Mekhilta DeRabbi Shimon Ben Yochai/Hebrew/merged.json`, blob `255efa854f2aad951612e3b0b02d679904fb2d78`.
- Schema: `schemas/Mekhilta_DeRabbi_Shimon_Ben_Yochai.json`, blob `93172ec62f6d5e6e85768e47962665070917f731`; copied without edits.
- The merged export identifies exactly one edition: `Mechilta de-Rabbi Simon b. Jochai, Dr. D. Hoffman, Frankfurt 1905`.
- [Research and verified printed-source comparison](https://github.com/Otzaria/otzaria/issues/5272#issuecomment-7242385514); [scan](https://archive.org/details/mekhiltaderabish00hoffuoft).

The archived export predates the current GCS distribution. The correction therefore checks the whole paragraph, book, edition and reference, and fails closed if any of them changes. The test does not download the archive, scan or any other network data.

The pipeline fixture uses this real schema and paragraph, plus synthetic neighboring addresses, a second edition and a source book. It seeds original natural and legacy line keys before the importer runs, checks both version and main text, retains the links, rejects stale char anchors only on the corrected side, and replays the build from the saved state. Synthetic IDs are intentional; the test never assumes v41 SQL IDs.
