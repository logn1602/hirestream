# ADR-0040: Accepting an offer ends the candidate's other open applications

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T2.18

## Context
- **What happened at full** (seed 1602, T2.17's second smoke): one internal candidate accepted
  two offers, on 2025-02-20 and 2025-02-21, both starting 2025-03-10. The workforce applied two
  transfers to the employee on one day, the truth counted two, and HRIS showed one move. It
  never happens at dev (NOTES, 2026-12-03).
- **Why the generator allowed it:** `ATS._decide_offer` closed only the application whose offer
  was accepted. The candidate's other applications went on through their stages, and one that
  already held an extended offer decided it on its own day, independently. Only an employee
  leaving tied a candidate's applications together (`left_company`).
- **What a real candidate does:** someone who accepts an offer stops interviewing. Any offer
  they still hold, they decline.
- **Shubh's call (2026-12-03):** fix it in the generator, in a follow-up to T2.17, with a unit
  test that forces the case and fails on the old generator. The double acceptance does not go on
  ground truth v5's list of changes a snapshot may not show (ADR-0041).

## Decision
1. **When a candidate accepts an offer, each of their other active applications ends at once,**
   with reason `accepted_other_offer`, by the candidate:
   - **one holding an extended offer declines it:** the offer becomes `declined`, decided at that
     moment, and the application `offer_declined`;
   - **any other is `withdrawn`;** its scheduled interviews are cancelled as `candidate_withdrew`,
     the scheduler's existing reason;
   - **the time** is the acceptance's, or the application's own last change when that came later
     the same day, so no history runs backwards.
2. **Nothing is drawn.** The random stream moves only where a candidate had another application
   open at an acceptance.
3. **Applications made after an acceptance go on.** Someone who started a new role may apply
   again, and a second move then comes on another day. Two transfers of one employee on one day
   stay a defect, which ADR-0041's check fails on.
4. **Enforced in** `ATS._end_other_applications`. The test
   `test_accepting_an_offer_ends_the_candidates_other_applications` makes employees apply often,
   pass every gate and accept every offer after a 20-day wait. On the old generator it failed:
   candidate C00000043 accepted a second offer from an application already open at the first
   acceptance. It now checks that a candidate accepts again only with an application made after
   the last acceptance, that nobody transfers twice in a day, and that both paths (withdrawn,
   and declined with an offer) ran.

## Alternatives considered
- **List the double acceptance as a duplicate in the truth:** rejected by Shubh. The generator
  should never make one, and a list entry would excuse it in every later run.
- **One open application per candidate:** a candidate couldn't apply while another application
  was open. Real candidates apply to several roles, and the job board's apply rates are
  calibrated with that (ADR-0016).
- **Leave the other offer to its decision day:** the existing path for an application no longer
  active marks the offer `rescinded`, which means the employer withdrew it. The candidate
  declined it.
- **Reason `candidate_withdrew`:** HT2 counts a `candidate_withdrew` at `applied` as a first-gate
  decision, in the truth and in gold. Nobody screened these applications: they are closures,
  like `left_company`, so they get a reason of their own.

## Consequences
- **Data changes at every preset,** wherever a candidate held another application at an
  acceptance:
  - **dev, seed 1602:** the 663 acceptances ended 9 other applications, all withdrawn (2 at
    `applied`, 3 at `recruiter_screen`, 1 at `phone_screen`, 3 at `onsite`); none held an offer;
  - **full, seed 1602** (T2.18's smoke, `smoke-full-20261203T175618Z-ac79f8`): the 8,067
    acceptances ended 150, of which 142 were withdrawn (41 at `applied`, 31 at
    `recruiter_screen`, 29 at `phone_screen`, 41 at `onsite`) and 8 declined an offer they
    held. No candidate accepted again from an application open at an earlier acceptance, and the
    ground truth passed all ten checks (ADR-0039, ADR-0041);
  - **tiny:** the report moved by 3 applications and 23 interviews.
- **The rest of a run moves too:** after the first ended application the ATS draws differ, so a
  seed's run is, from then on, another sample of the same config. Seed 1602's dev fill rate went
  from 0.859 to 0.853 and its HT3 ratio from 2.883 to 3.127, within the spread of five seeds.
- **Calibration at dev** (`make calibrate PRESET=dev`, five seeds) is 17 or 18 of 18 on every
  seed, before and after. In both, HT4's acceptance fails to fall on one seed in five (1606
  before, 1604 after), as ADR-0016 found.
- **Offers declined** now include ones declined for another offer. The truth and gold count them
  alike, from the same final ATS state, so the exact ATS checks still hold.
- **`outcome_reason`** in `fct_application_pipeline` gains the value `accepted_other_offer`. The
  state machine (S-ATS-03) already allows an active application to end as `withdrawn` at any
  stage, and as `offer_declined` at `offer`.
