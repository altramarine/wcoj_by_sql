#!/usr/bin/env python3
"""Compatibility entry point for benchmarks.robustness.plot_boxplot."""

import sys

from benchmarks.robustness import plot_boxplot


if __name__ == "__main__":
    plot_boxplot.main()
else:
    sys.modules[__name__] = plot_boxplot
