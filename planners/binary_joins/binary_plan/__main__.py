"""Read Datalog and base degree norms, then emit a pure binary join plan."""

from ..cli import run
from . import plan_query


def main():
    run(__doc__, plan_query)


if __name__ == '__main__':
    main()
