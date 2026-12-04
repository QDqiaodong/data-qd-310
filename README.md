# Bounded HTTP hedged reads

`Reader.get(path, hedge_after=..., timeout=...)` begins a GET against a primary replica. If it has no successful result by the hedge delay or it fails earlier, the reader may start one backup GET. The first complete HTTP 200 response within its caller deadline wins. Primary and backup work each have an independent in-flight limit shared by calls on one reader. A call attempts the backup once and skips it if no slot is available. Non-200 and read failures are reported if no attempted replica succeeds.

Use trusted endpoints for idempotent reads of equivalent replicas. This baseline consumes up to 1 MiB per response. A winner can return before the other request finishes. That request continues to hold its slot until its I/O finishes or fails, so response selection does not cancel server-side work. The deadline bounds the caller wait and is also used for socket timeout checks by workers.

## Run locally

Python 3.9+ and its standard library. Two real loopback replicas use synthetic response bytes. A synchronization event keeps the healthy primary busy until the backup response wins.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
winner=backup payload=replica_data returned_while_primary_waiting=true
```
