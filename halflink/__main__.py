"""Allow ``python -m halflink``."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
