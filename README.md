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

## Run locally

Python 3.9+ and its standard library. Two real loopback replicas use synthetic response bytes. A synchronization event keeps the healthy primary busy until the backup response wins.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B range_demo.py
```

Expected demonstration output

```text
winner=backup payload=replica_data returned_while_primary_waiting=true
```

`range_demo.py` truncates the primary mid-second-block and shows the backup continuing from the first unconfirmed block, then the version-switch failure with the retained prefix:

```text
delivered=11000 offsets=[0, 4096, 8192] primary_gets=1 backup_gets=1
stopped reason=version committed_offsets=[0] backup_gets=1
```
