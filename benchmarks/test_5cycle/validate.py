"""Compatibility import for tests.validation.flowlog.validate."""

import sys

from tests.validation.flowlog import validate

if __name__ == "__main__":
    validate.main()
else:
    sys.modules[__name__] = validate
