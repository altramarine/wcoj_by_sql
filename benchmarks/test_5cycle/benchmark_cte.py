"""Compatibility import for benchmarks.flowlog.benchmark_cte."""

import sys

from benchmarks.flowlog import benchmark_cte

if __name__ == "__main__":
    benchmark_cte.main()
else:
    sys.modules[__name__] = benchmark_cte
