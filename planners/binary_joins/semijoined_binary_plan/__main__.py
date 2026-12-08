"""Read Datalog and base norms, then emit a semijoin-enabled binary plan."""

from ..cli import run
from . import plan_query


def main():
    run(__doc__, plan_query)


if __name__ == '__main__':
    main()
