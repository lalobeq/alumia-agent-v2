# Reading the MYLAPS manuals

Four vendor PDFs. The one that matters for building the agent is
`MYLAPS_T&S_TCP-IP V2 Protocol Documentation_manual_ENG_v2021.1.pdf` — 15 A4 pages, and the
only description of the wire format that exists.

**Do not commit these.** They are the vendor's, not ours to redistribute — and `git rm` does
not take anything out of history, so a binary committed once is in every clone and in every
future snapshot of the repository, whatever its visibility is set to later. `.gitignore`
already excludes the whole directory; this README is the single exception.

## The trap: they do not extract as text

`pdftotext` appears to work. It exits cleanly, prints something plausible, and quietly omits
most of the document.

Checked on pages 9–11, which hold the device-info and race-info sections:

```
pdftotext -layout  →  969 non-space characters, 2 empty bullet lines
pdftotext -raw     →  969 non-space characters, 1 empty bullet line
pdftotext          →  969 non-space characters, 2 empty bullet lines
```

969 characters across three A4 pages is roughly one short paragraph. The pages are full.

What survives is the monospace message examples. What vanishes is every sentence around them,
and the field tables come out as *empty bullets* — the bullet character with nothing after it.
So the extraction reads like this:

```
                    GetInfo|
                              AckGetInfo|
|
                  GetInfo   AckGetInfo|
< (ServerName)@GetInfo@$|
> T&S@AckGetInfo@(RaceInfoRecord)@$|
```

The protocol exchange is there. The explanation of what any of it means is not, and neither is
the parameter appendix — the part that names every key a Passing record can carry, which is
precisely what you need to write the parser.

The cause is a font with no usable encoding in part of the document. There is nothing to fix and
no flag that helps; the text is not recoverable this way.

Why it is worth knowing in advance: the failure is silent. You get output, it looks like a
document, and you can work from it for an hour before noticing that the key list you were
looking for never appeared.

## Render the pages as images instead

```
pdftoppm -png -r 130 "MYLAPS_T&S_TCP-IP V2 Protocol Documentation_manual_ENG_v2021.1.pdf" protocol
```

Writes `protocol-01.png` … `protocol-15.png`. The last argument is a filename **prefix**, not a
directory — `pdftoppm` appends `-NN.png` itself. To render into a subdirectory, create it first
and prefix with it: `pdftoppm ... pages/protocol`.

The flags that matter:

- `-png` — the default is PPM, which is enormous and awkward to open.
- `-r 130` — DPI. At 130 the parameter tables are comfortably readable and each page is roughly
  300–500KB. Below about 100 the small table text starts to break up.

A page range, for the appendix you will keep coming back to:

```
pdftoppm -png -r 130 -f 11 -l 14 "MYLAPS_T&S_...pdf" appendix
```

**Mind the off-by-one.** The cover is unnumbered, so the footer on each page is always one behind
the image file: printed page 7 is `protocol-08.png`. The parameter appendix is printed pages
10–13, which is `-f 11 -l 14`. Page references elsewhere in this repository — in
`internal/protocol/testdata/` and on the wiki — are the *printed* number, the one in the footer.

What is on which page is tabulated on `docs/wiki/protocol-reference.html`, along with every field
identifier the appendix defines.

Then `open protocol-*.png` for the lot, arrow-key navigable.

`pdftoppm` and `pdfinfo` come from poppler (`brew install poppler`). `pdfinfo <file>` gives the
page count, which is how you know what range to ask for.

The rendered PNGs need no rule of their own: the directory is already excluded, so they will
not turn up as fifteen untracked files beside the PDFs.

## The other three

- **MYLAPS Timing & Scoring manual** — the software that connects to the agent. The TCP/IP
  exporter configuration lives here: how a location is pointed at an address and port, and the
  "Send ping" setting that the liveness watchdog depends on.
- **BibTag Timing System** and **BSD MYLAPS manual** — the hardware. Useful for understanding
  what a decoder does before it sends anything, including the repeat-read filtering that decides
  whether one runner crossing a mat produces one passing or five.

Same extraction problem may apply. Render them the same way.
