# Fonts used by the approved R031 layouts

The five exact font binaries are pinned in `../fonts.json`. Their combined unique
size is 708,592 bytes. They retain the licenses below; an Otzaria license for
original layout data does not replace these licenses. No font was substituted
when packaging the approved pages.

## Taamey D

Copyright 2021 Ben Denckla; Hebrew glyphs copyright 2009–2010 Yoram Gnat; relevant
Latin glyphs copyright 1999 URW. GPL version 2 only, with the font embedding
exception reproduced in `Taamey_D/LICENSE.txt`.

`Taamey_D/Taamey_D-original-1.23-sources.zip` preserves the upstream source release.
The approved R031 binary is a historical modified build, SHA-256
`82b0c87bcdc092a080db095e09754b432f6facec84cbfdbd10bbd645aaeec00c`.
It differs from the upstream 1.23 binary, SHA-256
`898a2952ae547ed90bb37077161e5b968de9f4a708989bed499d11b4ef60fa12`.
`Taamey_D/Taamey_D-R031.ttx` provides the complete editable XML representation of
the approved font's outlines, metrics and OpenType tables, exported with
FontTools. The historical modification script was not recovered. Recompiling
the XML can change binary serialization, padding and derived header fields;
no byte-identical rebuild from the original upstream source archive is claimed.
The approved binary remains the immutable font input to layout reproduction.

Upstream documentation and corresponding sources:
<https://bdenckla.github.io/MAM-basics/taamey-d/downloads/>.

## Frank Ruehl CLM

Copyright 2002–2011 Maxim Iorsh; relevant Latin glyphs copyright 1999 URW.
GPL version 2 only. **No font embedding exception is asserted for these files.**

The approved Medium and Bold binaries came unchanged from the Otzaria app's
`fonts/FrankRuehlCLM-{Medium,Bold}.ttf` files. The complete Culmus 0.133 source
distribution, its LICENSE and GNU-GPL, and the two editable FontForge SFD files
are included in `Culmus/`. The upstream source archive SHA-256 is
`d7bb75031bb91f691d5a0fea438953b960132a53ac9332192b2142ac9ff65309`.

The Bold binary matches the Culmus release binary. The approved Medium binary
does not match that release's TTF serialization. Its version 0.121, modification
timestamp and all 260 encoded glyph advance widths match `Frank-Medium.sfd` in
the source distribution. This is source provenance evidence, not a claim that
the current compiler reproduces every binary byte.

Upstream source:
<https://downloads.sourceforge.net/project/culmus/culmus/0.133/culmus-src-0.133.tar.gz>.

## Mekorot

Copyright 2021 The Mekorot Project Authors; niqqud and te'amim glyphs copyright
2022 The Noto Project Authors, from Noto Rashi Hebrew. SIL Open Font License 1.1.
The OFL texts, upstream authors/contributors and fork documentation are included
in `Mekorot/`. The copyright notices also remain embedded in both binaries.

The exact approved files came from `otzaria_mekorot` 1.4.2, repository
<https://github.com/palmoni5/mekorot>, commit
`9a6e62ef3e66a152873955f54ce85a3bcfe4e0e6`, `package/lib/`. That repository contains
the editable sources and `scripts/otzaria/build_family.py` for the modifications.
Original projects: <https://github.com/googlefonts/mekorot> and
<https://github.com/notofonts/hebrew>.
