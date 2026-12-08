"""Compatibility import for benchmarks.flowlog.plot_upstream."""

import sys

from benchmarks.flowlog import plot_upstream

if __name__ == "__main__":
    plot_upstream.main()
else:
    sys.modules[__name__] = plot_upstream
