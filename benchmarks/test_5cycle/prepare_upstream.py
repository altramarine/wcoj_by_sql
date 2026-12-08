"""Compatibility import for benchmarks.flowlog.prepare_upstream."""

import sys

from benchmarks.flowlog import prepare_upstream

if __name__ == "__main__":
    prepare_upstream.main()
else:
    sys.modules[__name__] = prepare_upstream
