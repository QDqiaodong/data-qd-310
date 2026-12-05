"""One foreground process for the shared-backup-group acceptance tests.

Runs a single ``Reader.get_group`` call and prints one JSON line describing the
result -- or the exception class, its ``reason`` and message -- to stdout.
"""
import argparse
import base64
import json
import sys

from hedged_read import Reader


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--primary', required=True)
    parser.add_argument('--backup', required=True)
    parser.add_argument('--group', required=True)
    parser.add_argument('--path', required=True)
    parser.add_argument('--hedge-after', type=float, required=True)
    parser.add_argument('--timeout', type=float, required=True)
    args = parser.parse_args(argv)

    def endpoint(text):
        host, _, port = text.rpartition(':')
        return host, int(port)

    reader = Reader(endpoint(args.primary), endpoint(args.backup))
    try:
        result = reader.get_group(
            args.path, group=endpoint(args.group),
            hedge_after=args.hedge_after, timeout=args.timeout)
    except BaseException as error:          # noqa: BLE001 - reported to the test
        print(json.dumps({
            'error': type(error).__name__,
            'reason': getattr(error, 'reason', None),
            'message': str(error),
        }), flush=True)
        return 0
    print(json.dumps({
        'replica': result.replica,
        'body': base64.b64encode(result.body).decode('ascii'),
    }), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
