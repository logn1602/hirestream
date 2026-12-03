# ADR-0043: X-03 waits two weeks too

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T3.0 (T3.0b)
- **Amends:** SPEC §12.2 (X-03), ADR-0031 decision 7 (a week, for X-03), ADR-0042 decision 4
  (X-03 keeps its week)

## Context
- **X-03** warns about an internal hire whose start is 7 or more days before the logical date and
  who has no `internal_transfer` movement for the application (ADR-0031 decision 7).
- **The same gap as X-02 (ADR-0042):** an internal hire can be a no-start too, and the ATS
  records it 1 to 10 days after the start. Until then the application reads `hired`, while the
  HRIS, correctly, never shows the move. ADR-0042 left X-03 at 7 days and named this exposure.
- **One more delay for X-03:** unlike a hire, an internal move can be exported late, 1 to 14
  days after it happens (`chaos.hris.retro_effective_days`, ADR-0005 §6). The row then carries
  its true `job_effective_date`, so gold still matches it to the hire (within 7 days, ADR-0026),
  but only once the file that shows it has arrived.
- **Shubh's call (2026-12-03):** the same change as X-02, 14 days, with the same test, in its own
  PR.

## Decision
1. **X-03 judges internal hires whose start is 14 or more days before the logical date**
   (`start_date_key <= date_sub(:logical_date, 14)`). SPEC §12.2's row says so.
2. **What 14 covers:** a no-start's correction (up to 10 days) with margin, and a late export (up
   to 14 days) exactly. A move exported 14 days late shows in the logical date's own file.
3. **Tested like X-02:**
   - the catalog test, as of 2025-03-10, judges an internal hire exactly 14 days back with no
     movement (a warning) and skips an uncorrected internal no-start 8 days back (with 7 days it
     judged it);
   - the test that ties X-02's grace to the generator now covers X-03 too: longer than the
     longest no-start correction, and at least the longest late export, at every preset.

## Alternatives considered
- **Keep X-03 at 7 days:** it would warn on correct data, as X-02 did, and also on any move
  exported 8 to 14 days late.
- **More than 14, for margin over late exports too:** Shubh chose the same 14 as X-02. A late
  export of 14 days whose file is also the missing snapshot day is the one case left at the edge.

## Consequences
- **A real miss is reported a week later,** as with X-02. X-03 stays a warning.
- **X-03's warnings at dev and full stay,** because neither is a timing gap. Each is a transfer
  HRIS exported late together with a leave change, which gold's first match types as that change
  (ADR-0041): at dev, E001278's on 2025-07-08 as `leave_end`; at full, E004571's on 2026-02-02 as
  `leave_start`.
- **No slack for the longest late export:** if a late export of 14 days ever lands on a missing
  snapshot day, X-03 can warn on correct data once. The test fails if the generator's late
  exports ever grow past the grace.

## References
- SPEC §12.2; ADR-0005 §6 (late exports); ADR-0026 (matching a move to a hire); ADR-0031
  decision 7; ADR-0042 (X-02).
