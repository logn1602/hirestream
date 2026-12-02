# ADR-0029: The job board fact: bot rules, keys and in-place date rebuilds

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.10

## Context
- **What SPEC fixes:**
  - §10.4: `fct_jobboard_event` has one row per deduped event, partitioned by `event_date_key`.
    `employee_sk` is null for external visitors and -1 if unresolved; `requisition_sk` is null
    without a requisition and -1 if unresolved.
  - §10.4: three bot rules, per visitor-day: more than 60 job views in any 10-minute window; a
    known bot user agent; a session with more than 100 job views and no other event types.
  - §10.4: `agg_jobboard_req_daily` sums each requisition-day with bots left out of every
    measure but `bot_views_excluded`.
  - §10.5: gold rebuilds the affected partitions, those silver touched plus the trailing 7 days.
- **What the generator does** (ADR-0007):
  - Bots come from a pool of 40 visitors, a quarter of them with known bot agents. Each bot
    session views 30 to 300 jobs, 1 to 8 s apart.
  - Every job view comes with the job's detail page view.
  - "Spoofed bots with 30 to 60 views should mostly go undetected."
- **What the truth held:** until now, no bot count at all. The generation report gave only the
  share (12.2% of events at dev).
- **Where gold lives:** every gold run so far wrote a new version (ADR-0024, ADR-0025). This
  fact is the largest table: 1.77 million events at dev, about ten times that at full.

## Decision
1. **Ground truth version 4** names the bots: `jobboard.bot_visitors`,
   `known_bot_agent_visitors` and `bot_events`. With them a check can count the people flagged and
   the bots missed, event by event.
2. **The bot rules,** per visitor-day (a visitor's events on one UTC date), in SPEC's order:
   - The first rule that matches names it, in `bot_rule`, and flags every event of that
     visitor-day, page views included.
   - `rapid_views`: more than 60 job views in any 10 minutes, a range window of 10 minutes less
     a millisecond over event time.
   - `bot_user_agent`: a known bot agent, meaning a crawler that names itself (bot, crawl,
     spider, slurp), a scraping framework (Scrapy), or an HTTP library (python-requests, urllib,
     curl, wget, Go's client). A test holds every agent the generator gives a known bot to the
     pattern, and every browser agent outside it.
   - `view_only_session`: a session with more than 100 job views and nothing else. A job view
     comes with the job's detail page (ADR-0007), so those page views don't count as something
     else; a search, a save, an application or any other page does.
3. **Keys:**
   - `employee_sk` is null for an external visitor; for an internal one, the `dim_employee`
     version in effect on the event's date, or -1;
   - `requisition_sk` is null for an event without a requisition, and -1 when silver doesn't
     have it.
4. **Rebuilding by date:** every rule looks at one date's events, so a date's partition is a
   function of that date's silver and the dimensions.
   - The first build, `--mode full`, or a new job board silver version writes every date into a
     new version, published as before.
   - Otherwise a run rewrites only the dates touched by silver runs the last build hasn't seen,
     plus the trailing `--reprocess-days`, inside the live version. This is how silver's own
     incremental runs write (ADR-0024).
   - Nothing is published then: the live version stays live, and a retry after a crash writes
     the same files.
   - The record keeps the silver runs and the silver version the build saw.
5. **The daily view** rebuilds from the live fact each run. `unique_visitors` counts the
   visitors who viewed the requisition that day.
6. **The record** counts suspected bots by rule and unresolved keys, for G-JB-01 and G-JB-02,
   which warn in T2.11. Neither stops a publish.
7. **One task per date:**
   - The events shuffle by visitor and date into about one task per date before the windows,
     one shuffle for all three.
   - The partitioned write uses as many tasks, which `write_table` now takes as well as
     `write_partitioned`.
   - On the session's 8 shuffle partitions, each task sorted dozens of dates at once, the
     layout that ran HRIS silver out of memory at full (ADR-0023).

## Alternatives considered
- **Rule 3 read literally**, with any page view counting as another event type. Every bot views
  each job's page, so the rule could never fire, on this data or any that renders a page per
  view.
- **Known bot agents as crawlers that name themselves only.** At tiny that missed 90 events of
  bots sending python-requests and Scrapy agents, which name a library rather than a bot.
- **A new version every run**, copying the untouched dates' files. Every run would copy the
  whole table to change a few dates.
- **A full rebuild every run.** The 10-minute windows would run over every event, every run, on
  the largest table.
- **Flagging only the session that broke a rule.** SPEC judges per visitor-day, and the same
  visitor's other sessions that day are the same bot.

## Consequences
- **At tiny** (a test), against the truth's bot visitors:
  - 175,202 rows, equal to silver and to the truth's expected events;
  - no person flagged, and no named bot missed;
  - 98.4% of bot events flagged. The 370 missed are 4 spoofed visitor-days with at most 53 job
    views in any 10 minutes.
- **At dev** (seed 1602, on a scratch lake and a throwaway ATS database):
  - 1,766,720 rows, equal to silver and to the truth's expected events.
  - The truth's bots sent 215,182 events (12.2%), 214,965 of them in silver. The rules flagged
    209,716 (11.9%, recall 97.6%): `rapid_views` 207,209, `bot_user_agent` 2,507.
  - No person was flagged, and no named bot was missed. The 5,249 bot events missed are 56
    spoofed visitor-days with at most 60 job views in any 10 minutes.
  - Every key resolves, including the 57,867 internal events' employees.
  - The daily view has 25,046 rows. Its views plus excluded bot views equal the fact's job
    views with a requisition: 583,512.
  - **The incremental path:** a new bronze object, 80 crawler events in one hour of
    2025-06-15, went through silver as an incremental run that touched that one date.
    - The next gold run rewrote just that date inside the live version.
    - The fact and the daily view then had the same fingerprints as a `--mode full` rebuild.
  - **The cost:**
    - The fact's full build took 15.9 s at an after-GC peak of 753 MB, against 19.9 s at
      819 MB before decision 7.
    - All ten gold tables took 27.9 s at 797 MB, with no full GC.
    - For comparison, silver's own jobs peak at 898 MB (job board), 895 MB (HRIS) and
      758 MB (scheduling) at dev, and each runs at full on the same 1 GB heap.
- **Rule 3 never fires on generated data:** a bot with over 100 views moves fast enough to break
  rule 1 first. It stays for slower crawlers.
- **The in-place rebuild means** a run that fails partway can leave some dates rewritten and
  others not. Each is still a correct function of its date, and the next run rewrites the rest.
- **For later tasks:**
  - T2.11 runs G-JB-01 and G-JB-02 as warnings.
  - T2.12 loads the partitions it touched.
  - T2.13's M10 reads the daily view.
- **Not run at full:** with dim_employee, this is the second table for the Phase 2 smoke run to
  watch (pace rule 5).

## References
- SPEC §6.5, §7.3, §10.1, §10.4, §10.5, §12.2, §13.1.
- ADR-0007 (job board traffic and bots), ADR-0015 (ground truth), ADR-0020 (job board silver),
  ADR-0024 (versioned tables), ADR-0026 (dim_employee).
