---
description: Merge the current branch's PR once it may merge, and sync main
---
Run this when CLAUDE.md's pace rules allow a merge (CI green, nothing flagged), or after I've said "merge" in this conversation.

1. `gh pr view --json number,title,state,baseRefName,mergeable,statusCheckRollup`: confirm the PR is open, based on `main`, mergeable, and every check passed. If not, stop and report.
2. `gh pr merge --merge --delete-branch`
3. `git switch main && git pull --ff-only`
4. `gh run list --branch main --limit 1`: confirm CI started on main, and report the merge commit SHA.
5. If this PR finished a phase, remind me about the milestone tag listed in docs/PROGRESS.md. Don't create tags unless I say so.
