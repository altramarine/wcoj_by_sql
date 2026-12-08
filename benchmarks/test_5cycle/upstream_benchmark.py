"""Compatibility import for benchmarks.flowlog.upstream_benchmark."""

import sys

from benchmarks.flowlog import upstream_benchmark

if __name__ == "__main__":
    upstream_benchmark.main()
else:
    sys.modules[__name__] = upstream_benchmark
