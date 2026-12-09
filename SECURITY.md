# Security

## Reporting

Email **privacy@cordata.tech**, or open a private advisory through GitHub's *Report a
vulnerability* on this repository. Please do not open a public issue for anything
exploitable.

Expect an acknowledgement within three working days. If a fix is warranted it ships as a
patch release with an entry in the changelog naming what was wrong; credit is given unless
you would rather it were not.

Supported: the most recent `0.x` release, once there is one. There is no long-term support
branch before `1.0`.

## What this package can reach

**It reads files and writes events, and opens no connection of its own.** The input is an
export of a warehouse's history that you made, and optionally OpenLineage events you
already have; the output goes to standard output or the file named by `--out`. It holds no
credential and needs none: the access to the warehouse that made the export was yours, and
read access to the history is all it takes. No module imports a network or database
client (`test_the_package_opens_no_connection`).

**It writes nothing to the warehouse**, because it never connects to one.

**Who ran a statement stays out of the events.** A history row names the user who ran it
(`created_by` on Databricks); the events carry tables, a job name and a time, and never
that user (`test_who_ran_a_statement_stays_out_of_the_events`).

## What goes into the events

Table names, the job, notebook or statement id each run came from, and when it ran. That
is metadata about processing rather than personal data, but a table name can be revealing
on its own, so where the events go deserves the same review as any other lineage you send.

## In scope

The conversion: an event that names a table, a run or a time the history did not hold;
something from the input reaching the output that should not; a crafted export that makes
the tool read or write outside the paths it was given.

Out of scope: the warehouse's own access controls, and what a reader of the events does
with them.
