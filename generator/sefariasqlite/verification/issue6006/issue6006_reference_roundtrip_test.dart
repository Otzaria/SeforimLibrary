import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:crypto/crypto.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:otzaria/bookmarks/models/bookmark.dart';
import 'package:otzaria/migration/database/line_content_codec.dart';
import 'package:otzaria/models/books.dart';
import 'package:otzaria/personal_notes/models/personal_note.dart';
import 'package:otzaria/personal_notes/services/personal_notes_service.dart';
import 'package:otzaria/personal_notes/storage/personal_notes_database.dart';
import 'package:otzaria/personal_notes/utils/note_anchor_utils.dart';
import 'package:otzaria/utils/text/text_manipulation.dart';
import 'package:seforim_library_updater/src/models/delta_manifest.dart';
import 'package:seforim_library_updater/src/services/patch_applier.dart';
import 'package:sqlite3/sqlite3.dart';

import '../test/support/zstd_test_lib.dart';

class _MemoryNotesDb implements PersonalNotesDatabase {
  final notes = <String, PersonalNote>{};

  @override
  Future<List<PersonalNote>> loadNotes(String bookId) async =>
      notes.values.where((note) => note.bookId == bookId).toList();
  @override
  Future<void> insertNote(PersonalNote note) async => notes[note.id] = note;
  @override
  Future<void> batchUpdateNotes(List<PersonalNote> changed) async {
    for (final note in changed) {
      notes[note.id] = note;
    }
  }

  @override
  Future<PersonalNote?> getNote(String id) async => notes[id];
  @override
  Future<void> updateNote(PersonalNote note) async => notes[note.id] = note;
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

void main() {
  final root = Platform.environment['ISSUE6006_FIXTURE'];
  if (root == null) throw StateError('ISSUE6006_FIXTURE is required');
  Map<String, dynamic> readJson(String name) =>
      jsonDecode(File('$root/$name').readAsStringSync())
          as Map<String, dynamic>;
  final proof = readJson('kotlin-roundtrip.json');
  const title = 'שיטה מקובצת על כתובות';

  setUpAll(() {
    final native = openZstdForTests();
    if (native == null) throw StateError('A local zstd library is required');
    LineContentCodec.openLibrary = () => native;
  });

  List<String> linesFromDatabase(String name) {
    final db = sqlite3.open('$root/$name', mode: OpenMode.readOnly);
    try {
      final codec = LineContentCodec.of(db);
      final lines = List<String>.filled(2947, '');
      final present = <int>{};
      for (final row in db.select('''
        SELECT l.lineIndex,c.content FROM line l
        JOIN line_content c ON c.id=l.id WHERE l.bookId=2818
      ''')) {
        final index = row['lineIndex'] as int;
        present.add(index);
        lines[index] = codec.text(row['content'])!;
      }
      // The relocation search must see every actual candidate, not empty padding.
      expect(
        present,
        containsAll([for (var index = 317; index <= 327; index++) index]),
      );
      return lines;
    } finally {
      db.close();
    }
  }

  test('published 84-link delta applies through the pinned Dart updater', () {
    final patch = File('$root/patch.db');
    final bytes = patch.readAsBytesSync();
    final digest = sha256.convert(bytes).toString();
    final target = File('$root/before.db').copySync('$root/applied-dart.db');
    final result =
        const PatchApplier(cacheSizeKib: 16384, hashCacheSizeKib: 16384).apply(
          dbPath: target.path,
          patchPath: patch.path,
          manifest: DeltaManifest(
            fromVersion: 41,
            toVersion: 42,
            fromSchemaVersion: 7,
            toSchemaVersion: 7,
            patchFormatVersion: 4,
            fromContentHash: proof['fromContentHash'] as String,
            toContentHash: proof['toContentHash'] as String,
            patchFiles: [
              PatchFileEntry(
                file: 'patch.db',
                compression: 'none',
                sha256: digest,
                size: bytes.length,
                uncompressedSha256: digest,
                uncompressedSize: bytes.length,
              ),
            ],
          ),
        );
    expect(result.resultHash, proof['toContentHash']);
    expect(result.booksTouched, contains(2818));
    final db = sqlite3.open(target.path, mode: OpenMode.readOnly);
    final fresh = sqlite3.open('$root/after.db', mode: OpenMode.readOnly);
    try {
      expect(db.select('PRAGMA foreign_key_check'), isEmpty);
      for (final query in [
        'SELECT * FROM book ORDER BY id',
        'SELECT * FROM line ORDER BY id',
        'SELECT id,hex(content) FROM line_content ORDER BY id',
        'SELECT * FROM tocEntry ORDER BY id',
        'SELECT * FROM line_toc ORDER BY lineId',
        'SELECT lineId,noteIndex,charPos,hasMarker,hex(body) FROM line_note ORDER BY lineId,noteIndex',
        'SELECT * FROM link ORDER BY id',
        'SELECT * FROM link_range ORDER BY linkId,side',
        'SELECT * FROM link_anchor ORDER BY linkId,side,charStart',
      ]) {
        expect(
          jsonEncode(db.select(query)),
          jsonEncode(fresh.select(query)),
          reason: query,
        );
      }
      expect(db.select('SELECT COUNT(*) n FROM link').single['n'], 84);
      expect(db.select('SELECT COUNT(*) n FROM link_anchor').single['n'], 21);
      expect(db.select('SELECT COUNT(*) n FROM link_range').single['n'], 15);
      for (final changed
          in (proof['changedLines'] as List).cast<Map<String, dynamic>>()) {
        expect(
          db.select('SELECT id FROM line WHERE id=?', [changed['beforeId']]),
          isEmpty,
        );
        expect(
          db.select('SELECT lineIndex FROM line WHERE id=?', [
            changed['afterId'],
          ]).single['lineIndex'],
          changed['lineIndex'],
        );
      }
    } finally {
      db.close();
      fresh.close();
    }
    File('$root/dart-roundtrip.json').writeAsStringSync(
      '${const JsonEncoder.withIndent('  ').convert({'status': 'passed', 'consumerHead': Platform.environment['ISSUE6006_CONSUMER_HEAD'], 'patchSha256': digest, 'resultHash': result.resultHash, 'booksTouched': result.booksTouched.toList()..sort(), 'requiresFullIndexRefresh': result.hasChangesOutsideBooksTouched, 'upserts': result.upserts, 'deletes': result.deletes, 'replacedLineIds': 2, 'retainedLinkAddresses': 84, 'retainedLinkAnchors': 21})}\n',
    );
  });

  test(
    'personal-note anchor follows the existing tail from 8b to 9a',
    () async {
      final oldLines = linesFromDatabase('before.db');
      final newLines = linesFromDatabase('applied-dart.db');
      const gap = 'כאן חסר כמו שתי דפים';
      final tail = oldLines[322].substring(
        oldLines[322].indexOf(gap) + gap.length,
      );
      final selected = stripHtmlIfNeeded(tail).trim();
      expect(selected.length, greaterThan(200));
      expect(stripHtmlIfNeeded(newLines[322]), isNot(contains(selected)));
      expect(stripHtmlIfNeeded(newLines[324]), contains(selected));
      await verifyNote(oldLines, newLines, selected, 323, 325, title);
    },
  );

  test('personal-note anchor relocates within the completed 9a line', () async {
    final oldLines = linesFromDatabase('before.db');
    final newLines = linesFromDatabase('applied-dart.db');
    final selected = stripHtmlIfNeeded(oldLines[324]).trim();
    final originalRange = locateAnchor(
      rawLine: oldLines[324],
      anchorText: selected,
    )!;
    final range = await verifyNote(
      oldLines,
      newLines,
      selected,
      325,
      325,
      title,
    );
    expect(
      range.start,
      originalRange.start + (proof['rawPrefixLength'] as int),
    );
    expect(range.end, originalRange.end + (proof['rawPrefixLength'] as int));
  });

  test(
    'bookmarks retain both canonical addresses and physical line indices',
    () {
      final before = sqlite3.open('$root/before.db', mode: OpenMode.readOnly);
      final after = sqlite3.open(
        '$root/applied-dart.db',
        mode: OpenMode.readOnly,
      );
      try {
        for (final index in [322, 324]) {
          final old = before.select(
            'SELECT heRef,id FROM line WHERE bookId=2818 AND lineIndex=?',
            [index],
          ).single;
          final current = after.select(
            'SELECT heRef,id FROM line WHERE bookId=2818 AND lineIndex=?',
            [index],
          ).single;
          expect(current['id'], isNot(old['id']));
          expect(current['heRef'], old['heRef']);
          final bookmark = Bookmark(
            ref: old['heRef'] as String,
            book: TextBook(id: 2818, title: title),
            index: index,
          );
          final restored = Bookmark.fromJson(
            jsonDecode(jsonEncode(bookmark.toJson())) as Map<String, dynamic>,
          );
          final expected = Bookmark(
            ref: current['heRef'] as String,
            book: TextBook(id: 2818, title: title),
            index: index,
          );
          expect(restored.bookmarkIdentity, expected.bookmarkIdentity);
          expect(restored.index, index);
          expect(restored.ref, current['heRef']);
        }
      } finally {
        before.close();
        after.close();
      }
    },
  );
}

Future<NoteAnchorRange> verifyNote(
  List<String> oldLines,
  List<String> newLines,
  String selected,
  int oldNumber,
  int newNumber,
  String title,
) async {
  final service = PersonalNotesService(
    database: _MemoryNotesDb(),
    random: Random(oldNumber),
  );
  final offset = stripHtmlIfNeeded(oldLines[oldNumber - 1]).indexOf(selected);
  expect(offset, greaterThanOrEqualTo(0));
  final note = (await service.addNote(
    bookId: title,
    bookContent: oldLines.join('\n'),
    lineNumber: oldNumber,
    content: 'הערת בדיקה מקומית',
    contentPlain: 'הערת בדיקה מקומית',
    contentFormat: PersonalNoteContentFormat.plain,
    selectedText: selected,
    sourceSelectedText: selected,
    sourceSelectionOffset: offset,
  )).single;
  final restored = (await service.loadNotes(
    bookId: title,
    bookContent: newLines.join('\n'),
  )).single;
  expect(restored.lineNumber, newNumber);
  expect(restored.status, PersonalNoteStatus.located);
  expect(restored.anchorText, note.anchorText);
  if (newNumber != oldNumber) expect(restored.lastKnownLineNumber, oldNumber);
  final rawLine = newLines[newNumber - 1];
  final range = locateAnchor(
    rawLine: rawLine,
    anchorText: restored.anchorText!,
    prefix: restored.anchorPrefix,
    suffix: restored.anchorSuffix,
    hintStart: restored.anchorStart,
  );
  expect(range, isNotNull);
  expect(
    normalizeAnchorText(
      stripHtmlIfNeeded(rawLine.substring(range!.start, range.end)),
    ),
    normalizeAnchorText(selected),
  );
  return range;
}
