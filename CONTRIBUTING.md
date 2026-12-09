# Contributing

Issues and pull requests are welcome. If you work with a coding agent, point it at
[AGENTS.md](AGENTS.md), the short form of this page; this one gives the reasons.

## What this package is for, so a change can be judged against it

Three rules decide most questions here, and a change that breaks one needs an argument
rather than a review.

**The events have to join up with the ones already sent.** A team that converts its
warehouse's history usually also runs `dbt-ol` or openlineage-spark. If a converted run
names a table differently from those, a reader sees two datasets where there is one, so a
dataset is named exactly as the warehouse's own OpenLineage integrations name it, and a
statement another producer already reported is left out rather than sent twice.

**It says what the history holds, and nothing more.** The history records what ran
against which tables. It does not say why, so no purpose, legal basis or classification is
inferred, and a row the tool cannot turn into a dataset is counted and reported rather
than dropped, so a reader can see how much of the history was left out.

**It is read-only by construction.** It reads an export and writes events. It opens no
connection and holds no credential, so it cannot write to a warehouse, and SECURITY.md can
say so with a test behind it.

## Running it

```bash
uv venv && uv pip install -e ".[dev]"
.venv/bin/pytest -q
.venv/bin/ruff check . && .venv/bin/ruff format --check . && .venv/bin/codespell
```

`pre-commit install`, once, runs ruff, codespell and a few file checks before each
commit, at the same versions CI pins in the `dev` extra.

**A new warehouse, or a new kind of row, starts with a capture.** A real export, scrubbed
of account ids and user names, in `tests/fixtures/` with a README naming where it came
from, the version, and what was replaced. A test built only on rows someone wrote by hand
tests what they expected the warehouse to record, which is not always what it does.

## Commits and pull requests

**Explain the reasoning, not the diff.** A commit message here is for the person who finds
this code in a year and wants to know why it is shaped this way.

**Sign your commits.** `git config commit.gpgsign true` with an SSH or GPG key; `main`
refuses unsigned ones.

**Sign off every commit, too:** `git commit -s`, which adds `Signed-off-by: Your Name
<you@example.com>`. It certifies, under the [Developer Certificate of
Origin](https://developercertificate.org), that you wrote the change or otherwise have the
right to submit it under Apache-2.0. It is the lightweight alternative to a contributor
licence agreement that the Linux kernel and the Linux Foundation's projects use,
OpenLineage among them. The DCO check fails a pull request with a commit whose sign-off
does not match its author; `git rebase --signoff main` adds the missing ones. Signing and
signing off are different things: the signature proves who made the commit, and the
sign-off is what they certify about it.

**Coding agents are welcome.** Saying that one helped is welcome too, though not required:
a line in the pull request on what it did and what you checked yourself tells a reviewer
where to look harder, and a commit trailer such as `Assisted-by: <tool>` is fine. Whoever
opens the pull request is responsible for every line in it, whatever wrote it, and has
read every one.

**How a change gets in.** Fork, branch, open a pull request against `main`. A merge needs
CI to pass on Python 3.12, 3.13 and 3.14, the DCO and workflow checks, and an approving
review from a code owner given after the last push; `main` takes no force pushes and
cannot be deleted. `.github/CODEOWNERS` lists separately the paths where a change is easy
to make and expensive to get wrong: how datasets are named, how rows become runs, the
producer, the dependencies and the workflows. A pull request touching one of those says in
its description which rule above it keeps. Release tags are created by maintainers only.

## Releases

The version has one source, `warehouse_lineage.__version__`, and `pyproject.toml` reads
it. Pushing a `v*` tag publishes to PyPI through trusted publishing; the workflow fails if
the tag disagrees with the version, or if `CHANGELOG.md` has no dated entry for it.
`workflow_dispatch` on the release workflow is a dry run: everything except the upload.

## Style

`ruff check` and `ruff format`, line length 100, Python 3.12 and up. Comments explain why
rather than what.
