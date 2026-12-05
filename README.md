# Bounded HTTP hedged reads

`Reader.get(path, hedge_after=..., timeout=...)` begins a GET against a primary replica. If it has no successful result by the hedge delay or it fails earlier, the reader may start one backup GET. The first complete HTTP 200 response within its caller deadline wins. Primary and backup work each have an independent in-flight limit shared by calls on one reader. A call attempts the backup once and skips it if no slot is available. Non-200 and read failures are reported if no attempted replica succeeds.

Use trusted endpoints for idempotent reads of equivalent replicas. This baseline consumes up to 1 MiB per response. A winner can return before the other request finishes. That request continues to hold its slot until its I/O finishes or fails, so response selection does not cancel server-side work. The deadline bounds the caller wait and is also used for socket timeout checks by workers.

## Same-version range continuation

`Reader.read_into(path, *, etag, length, block_size, digests, write_block, timeout)` delivers one immutable object identified by its strong ETag, in verified blocks, even when the primary replica drops the connection mid-transfer.

The object is described by the release manifest:

- `etag` — the manifest's strong ETag, quoted: `"` + 1–64 ASCII letters, digits, `.`, `_`, `-` + `"`.
- `length` — 1 byte to 8 MiB.
- `block_size` — 4096 to 65536 bytes.
- `digests` — one lowercase SHA-256 hex string per block, in order; the last block may be short.
- `write_block(offset, data)` — a synchronous receiver. `data` is an immutable `bytes` object, `offset` its byte offset.
- `timeout` — a finite number of seconds, greater than 0 and at most 60, shared by every replica read and callback.

Invalid arguments raise `ValueError` before any request is sent or callback invoked.

Every block is verified against its digest before it is handed over. Blocks are delivered once, in ascending offset order starting at 0, and a confirmed prefix is available to the receiver before the next block is read. A partially received, unverified or duplicate block is never delivered; the receiver keeps exactly the confirmed prefix on failure. If `write_block` raises, the exception propagates unchanged, no further request is made, and no block is retried.

### Reading and recovery

The read starts on the primary with `If-Match: <etag>` and one inclusive `Range: bytes=start-end` request. A `206` is a candidate only if it carries the same strong ETag, a matching `Content-Range` and an `Content-Length` equal to the requested span. If the primary transfer ends early, returns a non-candidate response, or a block fails verification, the read may continue on the backup from the first unconfirmed block boundary. Only one GET of this call is in flight at a time.

A `412` from any replica means that replica has published another version. It ends the call immediately with `reason == 'version'`, without reading that response's body and without asking the backup — even if the bytes already received happen to match the manifest. A backup `206` is still verified block by block; a matching version is not sufficient to commit bytes.

Any response body read into the application counts against the allowance, including bytes received before a cutoff, bytes that failed verification, and bytes read again from another replica. One call makes at most three GETs and reads at most `length + block_size` response-body bytes. Reaching either limit with work still outstanding stops the call.

### Errors

`RangeReadFailed` (a subclass of `ReadFailed`, which is an `OSError`) carries a string `reason`:

| reason | meaning |
| --- | --- |
| `version` | a replica answered the conditional request with `412` |
| `replica` | no healthy replica can advance the read, or a non-candidate response cannot be recovered |
| `capacity` | a slot needed to continue is held by another read |
| `budget` | continuing would exceed the GET count or response-body byte allowance |

An exhausted deadline raises `TimeoutError` instead. `read_into` and `get` on one `Reader` share the primary and backup slots. A slot is only reusable after its actual HTTP read has finished and cleaned up; it is not freed early because a block was committed or a caller stopped waiting. A read that cannot get a slot fails immediately rather than queueing.

### Client pattern: keep the confirmed prefix, detect a version switch

```python
import hashlib
from hedged_read import RangeReadFailed

block_size = 4096
digests = [hashlib.sha256(obj[i:i + block_size]).hexdigest()
           for i in range(0, len(obj), block_size)]
confirmed = bytearray()          # only ever extended, never rewound

def keep(offset, data):          # receiver commits synchronously
    assert offset == len(confirmed)
    confirmed.extend(data)

try:
    total = reader.read_into('/artifact', etag='"release-1.0"',
                             length=len(obj), block_size=block_size,
                             digests=digests, write_block=keep, timeout=10)
except RangeReadFailed as error:
    if error.reason == 'version':
        # The manifest moved to a new release. 'confirmed' is the exact
        # prefix that was already accepted; drop it and re-read the new
        # version under its new ETag rather than reusing partial bytes.
        ...
    else:
        ...              # replica / capacity / budget: retry later
else:
    assert total == len(obj)
```

The receiver must never roll back bytes it has already accepted. Because a version switch is reported as `reason == 'version'`, the caller can distinguish "bytes are stuck" from "the object changed underneath us" without comparing digests itself.

## Shared backup work across foreground processes

When several foreground processes on one host query the same small object, the backup replica only has to do that work once. `Reader.get_group(path, group=..., hedge_after=..., timeout=...)` hedges the primary exactly like `get`, but the backup branch is handed to a loopback **backup group** for that host instead of this reader performing it.

### Owning the group

`BackupGroup(backup, slots=1)` is a context manager. Entering it starts the group's control server (**the host process is the one that runs the group**, so it must stay up while foregrounds use it — readers restarting does not stop it):

```python
from hedged_read import BackupGroup

with BackupGroup(('127.0.0.1', backup_port), slots=1) as group:
    address = group.address          # (host, port), pass to every foreground
    ...                              # run foreground processes here
```

`backup` is the trusted backup endpoint as a `(host, port)` pair. `slots` is an integer from 1 to 4 (bools are rejected) and bounds the actual backup GETs the group will have in flight. `group.address` is the loopback address foregrounds pass to `get_group`; every foreground that shares a backup replica uses the same address. When the context exits, the group stops its own works, waits for their stop confirmations and shuts down.

Each acceptance scenario gives the group exactly one trusted backup. All backup work counted against a slot must go through it.

### Calling it

`Reader.get_group(path, *, group, hedge_after, timeout)`:

- `group` is the running group's `address`; the reader's own `backup` must point at the same trusted service.
- `path` is a `/`-prefixed request target of 1–256 visible ASCII characters; each exact string is its own small object.
- `hedge_after` and `timeout` are finite seconds with `0 <= hedge_after < timeout <= 30` (bools rejected).
- Invalid input raises `ValueError` before any HTTP request is made.

The primary is read with this instance's primary replica and primary slot limit, from the call's own deadline. The backup branch joins the group when the primary fails early or when the hedge delay passes. Any branch that returns a complete HTTP 200 of at most 1 MiB before the caller's deadline wins as `Response('primary', body)` or `Response('backup', body)`. A backup failure never cancels a primary read that may still succeed. If the deadline passes first, the call raises `TimeoutError`. If both branches fail, it raises `ReadFailed`; when the backup branch was denied capacity and the primary failed, it raises `BackupCapacity` (a `ReadFailed` subclass imported from `hedged_read`).

### Work identity, capacity and lost foregrounds

The group identifies a round of work by `path`. While a round is serving, other calls for the same path join it and receive exactly that round's complete body; joining never takes a second slot, even when slots are full. A different path that cannot get a slot has its backup branch rejected immediately (`BackupCapacity(reason='capacity')`) — no queue and no backup GET. A round of joined same-path calls starts one actual backup GET; no caller leaving starts a second one for that round.

A completed body is only given to the calls already joined to its round. Once handed out, the round is gone; the next call for that path starts fresh work with fresh bytes and never uses the old body as a cache.

Every actual GET carries an `X-Backup-Work` header uniquely identifying that work (1–64 letters, digits, `_` or `-`) and is a single GET on the original `path`. The trusted backup only writes its final HTTP response after that work exits; it also offers `POST /_backup_stop/<work ID>`, which is repeatable and answers `204` only once that work has exited and can never start again. The control request starts no object read, is not an actual GET and takes no work slot.

Leaving — a caller succeeding, reaching its deadline, or its process being terminated — never frees a slot for work that may still be running. A slot is reusable only after the work delivered its complete body, or after the backup confirmed with `204` that the work exited; if the group cannot confirm that, it keeps counting the slot. A call that reached a primary result, timed out, or died does not revoke another waiting call's claim, and the group never lets a caller's own deadline end work that another caller still waits on.

A round makes at most two actual backup GETs, never in parallel. If every joined caller leaves while the work could still deliver, the group asks the backup to stop that work and starts one replacement only once the stop is confirmed and only while a caller still waits. Success guarantees after repeated caller exits, and recovery from the group host itself failing or from the backup losing its cooperative interface, are out of scope; the concurrency and work-identity rules above still hold.

### Capacity snapshot

`group.status()` returns a dictionary:

- `waiters` — `path` to the number of joined foreground calls still waiting on that path's round.
- `capacity_denials` — total backup branches this group has rejected for capacity since the context was entered.

Status may change as calls progress; it is a snapshot for local checks and deliberately does not expose which internal work owns a slot.

### Local check (the acceptance shape)

With `slots=1`, read `/report` from one foreground while the backup holds its actual work; read it again from a second foreground. Each primary answers 503. Watch `group.status()` until both have joined, then check that only one actual `/report` work started before releasing the backup. Both foregrounds receive the same complete backup body. A third read after the backup changes its bytes must read the new bytes.

Then, with two foregrounds joined on `/report`, kill the first while its work is still running (even if a stop request has arrived but cannot be confirmed yet). Reading `/audit` must raise `BackupCapacity` and the backup must start no `/audit` work. Pause `/health`'s primary: its backup branch is denied by the same full slot, then let the healthy primary answer and get the primary result. Let the original work finish (or let a real stop succeed and the replacement run); the surviving `/report` foreground still receives its correct body. At most two actual `/report` GETs happen in that round, tracked from work start to exit with peak overlap 1. Reading `/audit` again now finds its own bytes on the backup.

## Run locally

Python 3.9+ and its standard library. Two real loopback replicas use synthetic response bytes. A synchronization event keeps the healthy primary busy until the backup response wins.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B range_demo.py
```

`test_group.py` runs the multi-process acceptance scenarios above: the group lives in the test process and each foreground is a separate `python -B group_worker.py` process.

Expected demonstration output

```text
winner=backup payload=replica_data returned_while_primary_waiting=true
```

`range_demo.py` truncates the primary mid-second-block and shows the backup continuing from the first unconfirmed block, then the version-switch failure with the retained prefix:

```text
delivered=11000 offsets=[0, 4096, 8192] primary_gets=1 backup_gets=1
stopped reason=version committed_offsets=[0] backup_gets=1
```
