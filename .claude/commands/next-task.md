---
description: Start the next HireStream task from docs/PROGRESS.md
argument-hint: "[optional task id, e.g. T1.3]"
---
Start task $ARGUMENTS. If no task id was given, take the first unchecked task in docs/PROGRESS.md.

1. Verify identity: `git var GIT_AUTHOR_IDENT` must show `logn1602 <90748064+logn1602@users.noreply.github.com>`, and `gh auth status` must show logn1602. If either is wrong, stop and tell me.
2. `git switch main && git pull --ff-only` (skip the pull if no remote exists yet). The working tree must be clean.
3. Read the task in docs/PROGRESS.md, every docs/SPEC.md section it references, related ADRs, and the code it will touch.
4. Reply with a plan: goal, files to create or change, tests, commands you'll run, risks and open questions, and the branch name (`<type>/<task-id>-<slug>`).
5. Stop and wait for my approval only on a stop condition in CLAUDE.md's pace rules (a new dependency, a deviation from SPEC, deleting or rewriting existing data, or a design question SPEC doesn't answer). Otherwise create the branch from an up-to-date main and start, committing in small Conventional Commits with tests alongside the code.
