---
description: Start the next HireStream task from docs/PROGRESS.md
argument-hint: "[optional task id, e.g. T1.3]"
---
Start task $ARGUMENTS. If no task id was given, take the first unchecked task in docs/PROGRESS.md.

1. Verify identity: `git var GIT_AUTHOR_IDENT` must show `logn1602 <90748064+logn1602@users.noreply.github.com>`, and `gh auth status` must show logn1602. If either is wrong, stop and tell me.
2. `git switch main && git pull --ff-only` (skip the pull if no remote exists yet). The working tree must be clean.
3. Check the `equality` and `drills` workflows on main (ADR-0050, ADR-0057). This lists every failed run there that docs/PROGRESS.md doesn't name by its run id:
   ```bash
   for workflow in equality.yml drills.yml; do
     gh run list --workflow "$workflow" --branch main --limit 20 \
       --json databaseId,event,headSha,conclusion,createdAt,url \
       --jq '.[] | select(.conclusion | IN("failure", "timed_out", "startup_failure")) | "\(.databaseId) \(.event) \(.headSha[0:7]) \(.createdAt) \(.url)"' \
       | while read -r id rest; do grep -q "$id" docs/PROGRESS.md || echo "unanswered: $workflow $id $rest"; done
   done
   ```
   If it prints anything, fixing that failure is the task, ahead of the one named or the first unchecked one, unless I say otherwise. Read `gh run view <id> --log-failed`, plan the fix as a sub-task of the task it broke, and name every run it answers in the fix's PROGRESS row. Cancelled runs (by hand, or replaced while waiting) and runs still going decide nothing; a run out of time fails, since its step stops itself.
4. Read the task in docs/PROGRESS.md, every docs/SPEC.md section it references, related ADRs, and the code it will touch.
5. Reply with a plan: goal, files to create or change, tests, commands you'll run, risks and open questions, and the branch name (`<type>/<task-id>-<slug>`).
6. Stop and wait for my approval only on a stop condition in CLAUDE.md's pace rules (a new dependency, a deviation from SPEC, deleting or rewriting existing data, or a design question SPEC doesn't answer). Otherwise create the branch from an up-to-date main and start, committing in small Conventional Commits with tests alongside the code.
