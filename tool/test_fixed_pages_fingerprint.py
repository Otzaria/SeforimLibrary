"""Exercise source fingerprints against the production SQLite definitions."""
import sqlite3
import unittest
from pathlib import Path

import fixed_pages as fp

try:
    import zstandard
except ImportError:
    zstandard = None


ROOT = Path(__file__).resolve().parents[1]
DATABASE_SQL = ROOT / "dao/src/commonMain/sqldelight/io/github/kdroidfilter/seforimlibrary/db/Database.sq"
DICTIONARY = ROOT / "generator/common/src/jvmMain/resources/zstd/line_content.zdict"


class SourceFingerprintTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript(DATABASE_SQL.read_text(encoding="utf-8"))
        self.db.executescript("""
            INSERT INTO category(id,parentId,title) VALUES (1,NULL,'ספרייה'),(2,1,'הלכה'),(3,1,'אחר');
            INSERT INTO source VALUES (1,'מקור');
            INSERT INTO book(id,categoryId,sourceId,title) VALUES (1,2,1,'מסכת א'),(2,3,1,'מסכת ב');
            INSERT INTO line(id,bookId,lineIndex,content) VALUES (10,1,0,'שורה א'),(11,1,1,'שורה ב');
            INSERT INTO line_note VALUES (10,0,0,0,'הערה');
            INSERT INTO book_version(id,bookId,versionTitle) VALUES (1,1,'דפוס');
            INSERT INTO version_line VALUES (1,10,'שורה א',5);
            INSERT INTO author VALUES (1,'מחבר'),(2,'אחר');
            INSERT INTO book_author VALUES (1,1),(2,2);
            INSERT INTO pub_place VALUES (1,'וילנא');
            INSERT INTO book_pub_place VALUES (1,1);
            INSERT INTO pub_date VALUES (1,'תר״ס');
            INSERT INTO book_pub_date VALUES (1,1);
            INSERT INTO generation VALUES (1,'אחרונים');
            INSERT INTO book_generation VALUES (1,1);
            INSERT INTO topic VALUES (1,'נושא');
            INSERT INTO book_topic VALUES (1,1);
            INSERT INTO default_targum VALUES (1,2,0);
        """)

    def fingerprint(self):
        return fp.fingerprint(self.db, 1)

    def test_normalized_inputs_affect_only_books_that_reference_them(self):
        original = self.fingerprint()
        changes = [
            "UPDATE author SET name='תיקון' WHERE id=1",
            "UPDATE book_author SET authorId=2 WHERE bookId=1",
            "UPDATE pub_place SET name='ירושלים'",
            "UPDATE pub_date SET date='תש״ס'",
            "UPDATE generation SET name='ראשונים'",
            "UPDATE topic SET name='נושא חדש'",
            "UPDATE category SET title='שורש חדש' WHERE id=1",
            "UPDATE source SET name='מקור אחר'",
            "UPDATE default_targum SET position=1",
            "UPDATE book_version SET versionTitle='מהדורה אחרת'",
            "UPDATE version_line SET content='נוסח אחר'",
        ]
        for change in changes:
            with self.subTest(change=change):
                self.db.execute("SAVEPOINT mutation")
                self.db.execute(change)
                self.assertNotEqual(original, self.fingerprint())
                self.db.execute("ROLLBACK TO mutation")
                self.db.execute("RELEASE mutation")

        self.db.execute("UPDATE author SET name='תיקון אחר' WHERE id=2")
        self.db.execute("UPDATE category SET title='קטגוריה אחרת' WHERE id=3")
        self.db.execute("INSERT INTO book_protection VALUES (1,1)")
        self.db.execute("INSERT INTO banner VALUES (1,'קרדיט')")
        self.db.execute("INSERT INTO book_banner VALUES (1,1)")
        self.db.execute("UPDATE generation SET id=8")
        self.db.execute("UPDATE book_generation SET generationId=8")
        self.db.execute("UPDATE book SET leadsShelf=1,unlisted=2 WHERE id=1")
        self.assertEqual(original, self.fingerprint())

    @unittest.skipUnless(zstandard, "requires real zstd")
    def test_split_inherited_versions_and_mixed_compression_preserve_the_hash(self):
        original = self.fingerprint()
        self.db.executescript("""
            CREATE TABLE line_content(id INTEGER PRIMARY KEY, content TEXT NOT NULL);
            INSERT INTO line_content SELECT id,content FROM line;
            ALTER TABLE line DROP COLUMN content;
            ALTER TABLE version_line RENAME TO old_versions;
            CREATE TABLE version_line(versionId INTEGER, lineId INTEGER, content TEXT,
                charCount INTEGER NOT NULL, PRIMARY KEY(versionId,lineId));
            INSERT INTO version_line SELECT versionId,lineId,NULL,charCount FROM old_versions;
            DROP TABLE old_versions;
            CREATE TABLE zstd_dict(id INTEGER PRIMARY KEY, dict BLOB NOT NULL);
        """)
        dictionary = zstandard.ZstdCompressionDict(DICTIONARY.read_bytes())
        codec = zstandard.ZstdCompressor(dict_data=dictionary)
        self.db.execute("INSERT INTO zstd_dict VALUES (?,?)", (dictionary.dict_id(), dictionary.as_bytes()))
        self.db.execute("UPDATE line_content SET content=? WHERE id=10", (codec.compress("שורה א".encode()),))
        simple = zstandard.ZstdCompressor()
        self.db.execute("UPDATE line_content SET content=? WHERE id=11", (simple.compress("שורה ב".encode()),))
        self.db.execute("UPDATE line_note SET body=?", (codec.compress("הערה".encode()),))

        queries = []
        self.db.set_trace_callback(queries.append)
        inputs = fp.SourceInputs(self.db)
        self.assertEqual(original, fp.fingerprint(self.db, 1, inputs))
        self.assertEqual([[0,"שורה א"]], inputs.lines(1, 0, 0))
        self.assertEqual([[1,"שורה ב"]], inputs.lines(1, 1, 1))
        self.db.set_trace_callback(None)
        self.assertEqual(1, sum("SELECT dict FROM zstd_dict" in s for s in queries))
        self.assertEqual(1, sum("FROM sqlite_master" in s for s in queries))

        self.db.execute("DELETE FROM zstd_dict")
        with self.assertRaisesRegex(ValueError, "Missing Zstd dictionary"):
            self.fingerprint()
