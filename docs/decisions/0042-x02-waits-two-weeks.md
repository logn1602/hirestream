# ADR-0042: X-02 waits two weeks for a hire to reach the HRIS

- **Status:** Accepted; decision 4 (X-03 keeps its week) replaced by ADR-0043
- **Date:** 2026-12-03
- **Task:** T3.0
- **Amends:** SPEC §12.2 (X-02's 7 days) and ADR-0031 decision 7 (a week, for X-02)

## Context
- **SPEC §12.2:** X-02 warns about an external hire whose start is 7 or more days before the
  snapshot and who isn't in the HRIS, no-starts left out. ADR-0031 decision 7 gave X-02 and X-03
  the same week, "so that both sources had time to show them".
- **What a week doesn't cover:** the ATS records a no-start 1 to 10 days after the start date
  (`no_start_correction_delay_days`, ADR-0008). Until then the application reads `hired` and
  the offer `accepted`, while the HRIS, correctly, never shows the person. From 7 to 10 days
  after such a start, X-02 warns on correct data.
- **Seen at full** (T2.18's smoke, seed 1602): X-02 warned on one row, A000431244, an external
  hire starting 2026-06-21, nine days before the logical date. Replaying the run showed its
  offer as a no-start, its correction not yet due.
- **Nothing else holds a hire's first HRIS row back for long:** hires are never exported late
  (ADR-0008), and a missing snapshot day only moves the row to the next file. Late exports
  (1 to 14 days) hold changes to people already in the HRIS.
- **Shubh's call (2026-12-03):** 14 days, to cover the 10 with margin, recorded as a SPEC change.

## Decision
1. **X-02 judges external hires whose start is 14 or more days before the logical date**
   (`o.start_date <= date_sub(:logical_date, 14)` in `config/dq/checks.yaml`). SPEC §12.2's row
   reads 14 d.
2. **Why 14:** the longest no-start correction (10 days), a missing snapshot day, and a few days'
   margin. Two whole weeks also put the cutoff on the logical date's weekday.
3. **Pinned by tests:**
   - the catalog test judges, as of 2025-03-10, a hire 14 days back that the HRIS lacks (a
     warning) and a `hired` application 8 days back that the HRIS lacks, a no-start whose
     correction hasn't come (not judged; with 7 days it was);
   - a test fails unless X-02's grace is longer than the generator's longest no-start
     correction, at every preset.
4. **X-03 keeps its week.** Only X-02 was asked for; its exposure is under Consequences.

## Alternatives considered
- **Keep 7 days and accept the warnings:** a check that warns on correct data teaches people to
  skip its warnings, and a real miss then goes with them.
- **10 days, exactly the generator's maximum:** no margin for a missing snapshot day or an
  extract that runs late, so the same warning can come back at the edge.
- **Read the delay from the generator's config:** DQ checks the data as a real platform would,
  and a real ATS publishes no such setting. The test ties the two together instead.
- **Leave out hires whose offer is `accepted` but not yet started in the HRIS:** that is every
  hire X-02 exists to catch.

## Consequences
- **A real miss is reported a week later:** an external hire the HRIS never shows now warns 14
  days after the start, not 7. X-02 stays a warning that blocks nothing.
- **On T2.18's full run** the warning goes: A000431244's start is 9 days back, inside the
  grace, and no other external hire is missing (X-02 run on the kept lake: pass, 0). On the dev
  lake (seed 1602) it passes, as it did before.
- **X-03 has the same exposure:** an internal no-start also reads `hired` until its correction,
  and X-03 judges internal hires after 7 days. No run has shown it yet: X-03's one warning at
  full is a transfer gold typed `leave_start` (ADR-0041). Raising X-03's week is a separate
  decision.
- **Daily runs (T3.2):** the gate judges a shorter stretch of hires, ending two weeks back, so a
  backfill's last two weeks of external hires are judged only by later runs.

## References
- SPEC §12.2; ADR-0005 §6 (HRIS chaos); ADR-0008 (no-starts, and hires never exported late);
  ADR-0031 decision 7; ADR-0041 (X-03's warning at full).
