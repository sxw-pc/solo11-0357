# Structured apply ownership desk

A local model for application, operations, and release teams sharing a declaratively managed workload. A manager submits a full statement of **its own** present intent. The system records the resulting exact values and claims. A separate publication channel captures immutable releases and consumers advance through those releases in order.

Python 3.11+ and SQLite are sufficient. IDs are synthetic role labels supplied by a trusted local operator. No network, cluster, authentication provider, or Kubernetes process is involved.

```sh
python -B -m fieldapply --db demo.sqlite demo
python -B -m fieldapply --db demo.sqlite snapshot field_claims
python -B -m fieldapply --db demo.sqlite audit
python -B -m unittest discover -s tests -t . -v
```

`demo` requires a fresh ledger and shows a conflicted change, a scoped transfer, keyed omission, and a recovered ordered delivery. The first `command` or `demo` initializes the file. `snapshot` accepts a projection name or returns all tables. `audit` opens the file read-only, runs the original requests against a fresh in-memory database, and compares every business projection, the original input chain, and the output log. Its exit status is 1 on divergence. Local tamper detection assumes the whole file and all evidence are not coherently rewritten.

## Commands

Use `python -B -m fieldapply --db state.sqlite command REQUEST KIND --json PAYLOAD`. `--file FILE` reads the same payload from disk. Command IDs are unique across the database. A byte-equivalent canonical request under the same ID returns its prior result. A different payload under that ID is rejected. To retry after a business rejection, submit a fresh request ID and, for apply, a fresh attempt ID.

| Kind | Payload | Result |
| --- | --- | --- |
| `contract-create` | `contract` | Draft schema |
| `view-add` | `contract`, `view`, `shape` | Compatible canonical bindings |
| `contract-seal` | `contract` | Immutable views |
| `object-register` | `object_id`, `contract` | Revision zero |
| `apply` | `attempt`, `object_id`, `manager`, `base`, `view`, `document`, optional `transfer` and `preview` | All resulting leaves and claim changes or a reason |
| `transfer-prepare` | `plan`, `object_id`, `recipient`, `mode`, `base`, `scope` | Required donor approvals |
| `transfer-approve` / `transfer-revoke` | `plan`, `donor`, `path` | Current donor decision |
| `channel-open` | `channel`, `object_id`, `gate_manager`, `gate_path`, `lease_dir` | Revision publication contract and one local lease directory |
| `publisher-takeover` | `channel`, `plan` | Recoverable publisher succession coordinated by the channel lease |
| `publish` | `channel`, `revision`, `publisher` | Frozen release serial and exact leaves |
| `subscribe` | `channel`, `consumer` | Independent consumer at serial zero |
| `consume` | `channel`, `consumer`, `serial` | Pinned release content or cursor error |

`shape` contains `scalars` and `lists`. A scalar names a wire path array, canonical `slot`, and `kind`. A list names a wire path array, canonical `slot`, identity field `key`, and `fields`. Each entry field names a wire field, canonical slot, and kind. `string`, `integer`, `boolean`, and `string-list` are supported. A scalar canonical address is `["scalar", slot]`. A list leaf address is `["list", slot, entry, field]`. Every equivalent view must map the exact same canonical slots and kinds. Objects keep the contract selected at registration for their lifetime.

List entry order carries no meaning. Partial declarations identify entries by their configured identity field and claim individual leaves. Explicit `false`, zero, and an empty atomic string list are values. An empty keyed list withdraws that manager's former claims in the list. Omission removes the submitting manager's claim and deletes only leaves with no remaining claim. Equal declarations may share a claim. A conflict aborts the entire write, including unrelated leaf additions and omissions. The result records every conflicting path in stable order. A revision advances for value changes and ownership-only changes alike. `preview` records the projected result without moving the revision or consuming a handoff.

A transfer scope is an array of `{ "path": [...], "donors": [...] }`. A shared handoff preserves values and donor claims. An exclusive handoff removes every scoped live donor, requires all their approvals, and can change the value. The proposed intent must cover every scoped path. Unscoped conflicts still fail atomically. A change to the current object revision fences older plans. An exclusive publication gate checks the exact claim set on its designated field. Previous serials continue to deliver the state they originally published.

## Publisher succession and lease recovery

`publish` adjudicates twice: the publisher must equal the channel's recorded `gate_manager`, and that manager must hold the gate field as an **exclusive** claim. Moving only the field claim with an ordinary `apply` transfer therefore leaves both the old and the new publisher unable to release. `publisher-takeover` performs the succession as one normal, idempotent, recoverable command instead.

Each channel registers exactly one local `lease_dir` at `channel-open`; that directory is reused before and after every failure and never relocated. A succession first writes a uniquely named `prepared.<request>.json` lease, then atomically `os.replace`s it onto `current.json`. The replacement is the durable selection point:

- if the replacement fails, `current.json` still names the prior publisher. The plan stays `prepared`, the old publisher keeps the exclusive gate, and the standby is rejected by `publish`. Retrying the **same request id** reuses the prepared lease and finishes; the plan is consumed only on success.
- if the process exits after the replacement but before the ledger receipt exists, retrying the same request adopts the already-selected lease and completes the handoff. Unrelated writes from another process (for example an `apply` on a different field) commit normally in the gap and are preserved: recovery re-reads current claims at commit time and advances to the new object revision rather than overwriting it.
- a lease selected by a *different* real succession can never backfill an unanswered request (`foreign_lease`), even when it selected the same successor and value. A genuinely later request (such as an approved handback) legitimately builds on the new governing lease.

The committed succession is recorded in `publisher_successions`, keyed by the originating request id with its lease generation, so a journal retry and the read-only `audit` reconstruct the exact same commitment. During audit replay the lease directory is redirected into an isolated temporary root and the stored command outcome selects the branch, keeping reconstruction independent of any live lease state. Two duty officers can never hold publication rights simultaneously: every succession swaps the exclusive claim and the channel's `gate_manager` together inside one transaction.
