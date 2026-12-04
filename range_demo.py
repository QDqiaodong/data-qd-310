"""Minimal runnable example of same-version, block-committing continuation.

Two loopback replicas serve a synthetic immutable object.  The primary
truncates its response in the middle of the second block, so the reader
commits the first block, then continues from the second block on the backup.
A second run points the backup at the next release (same bytes, new ETag) so
the caller can see how a version switch is reported.
"""
import hashlib
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from hedged_read import RangeReadFailed, Reader

ETAG = '"release-1.0"'
OTHER = '"release-2.0"'
BLOCK = 4096
OBJECT = bytes(range(256)) * 41 + b'\3' * 504      # three blocks, last is short
DIGESTS = tuple(
    hashlib.sha256(OBJECT[i:i + BLOCK]).hexdigest()
    for i in range(0, len(OBJECT), BLOCK)
)


class Replica:
    def __init__(self, etag=ETAG, truncate_after=None):
        self.etag = etag
        self.truncate_after = truncate_after
        self.requests = []

    def handler(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def do_GET(self):
                ranges = self.headers.get('Range')
                cond = self.headers.get('If-Match')
                outer.requests.append((self.path, ranges, cond))
                if ranges is None:
                    return self._whole()
                if cond != outer.etag:
                    return self._empty(412)
                start, end = (int(part) for part
                              in ranges[len('bytes='):].split('-'))
                body = OBJECT[start:end + 1]
                self.send_response(206)
                self.send_header('ETag', outer.etag)
                self.send_header('Content-Range',
                                 'bytes %d-%d/%d' % (start, end, len(OBJECT)))
                self.send_header('Content-Length', str(end - start + 1))
                self.end_headers()
                if outer.truncate_after is not None:
                    try:
                        self.wfile.write(body[:outer.truncate_after])
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    self.close_connection = True
                    try:
                        self.connection.close()
                    except OSError:
                        pass
                else:
                    try:
                        self.wfile.write(body)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            def _whole(self):
                self.send_response(200)
                self.send_header('Content-Length', str(len(OBJECT)))
                self.end_headers()
                try:
                    self.wfile.write(OBJECT)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def _empty(self, status):
                self.send_response(status)
                self.send_header('Content-Length', '0')
                self.end_headers()

            def log_message(self, fmt, *args):
                pass

        return Handler


@contextmanager
def serving(replica):
    server = ThreadingHTTPServer(('127.0.0.1', 0), replica.handler())
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
    thread.start()
    try:
        yield server.server_address
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def demonstrate():
    released = []
    primary = Replica(truncate_after=BLOCK + 100)
    backup = Replica()

    with serving(primary) as first, serving(backup) as second:
        reader = Reader(first, second)
        total = reader.read_into(
            '/artifact', etag=ETAG, length=len(OBJECT), block_size=BLOCK,
            digests=DIGESTS,
            # Append-only receiver: keep the confirmed prefix, never rewind.
            write_block=lambda offset, data: released.append((offset, data)),
            timeout=5)
        print('delivered=%d offsets=%s primary_gets=%d backup_gets=%d'
              % (total, [offset for offset, _ in released],
                 len(primary.requests), len(backup.requests)))

    # The backup has published the next release (identical bytes, new ETag).
    released = []
    primary = Replica(truncate_after=BLOCK + 100)
    backup = Replica(etag=OTHER)
    with serving(primary) as first, serving(backup) as second:
        reader = Reader(first, second)
        try:
            reader.read_into(
                '/artifact', etag=ETAG, length=len(OBJECT), block_size=BLOCK,
                digests=DIGESTS,
                write_block=lambda offset, data: released.append((offset, data)),
                timeout=5)
        except RangeReadFailed as error:
            print('stopped reason=%s committed_offsets=%s backup_gets=%d'
                  % (error.reason, [offset for offset, _ in released],
                     len(backup.requests)))


if __name__ == '__main__':
    demonstrate()
