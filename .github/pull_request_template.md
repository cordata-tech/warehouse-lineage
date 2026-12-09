## What this changes, and why

<!-- What a user would notice, and the reasoning behind the change. The diff shows the how. -->

## Which rule it keeps

<!-- Only if it touches a path CODEOWNERS lists separately: how datasets are named, how rows
become runs, the producer, the dependencies or the workflows. Otherwise delete this section. -->

## Checklist

- [ ] A test for the behaviour, named for what it protects; for a bug fix, it fails without the fix
- [ ] `pytest -q`, `ruff check .`, `ruff format --check .` and `codespell` pass
- [ ] A line under `## Unreleased` in `CHANGELOG.md`, and the README if it describes what changed
- [ ] Every commit is signed off (`git commit -s`) and signed

## Did a coding agent help? (optional)

<!-- Agents are welcome, and telling us is welcome, not required. If one helped, a line on
what it did and what you checked yourself tells a reviewer where to look. Either way, you
are responsible for every line and have read every one. -->
