#!/usr/bin/env python3
"""Compatibility entry point for benchmarks.robustness.plot_comparison."""

import sys

from benchmarks.robustness import plot_comparison


if __name__ == "__main__":
    plot_comparison.main()
else:
    sys.modules[__name__] = plot_comparison
