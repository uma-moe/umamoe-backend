import re
import sys
from pathlib import Path
from typing import NamedTuple
from urllib.parse import parse_qsl, unquote, urlsplit


class DatabaseTarget(NamedTuple):
    host: str
    port: int
    name: str


def database_target(path):
    with Path(path).open(encoding="utf-8-sig") as file:
        urls = [
            line.strip().split("=", 1)[1]
            for line in file
            if line.strip().startswith("DATABASE_URL=")
        ]

    if len(urls) != 1:
        raise ValueError

    url = urlsplit(urls[0])
    if url.scheme not in {"postgres", "postgresql"} or not url.hostname or url.fragment:
        raise ValueError

    # Query parameters can override the connection target in a PostgreSQL URL.
    overrides = {"database", "dbname", "service", "host", "hostaddr", "port"}
    if any(key.lower() in overrides for key, _ in parse_qsl(url.query)):
        raise ValueError

    name = unquote(url.path[1:])
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,62}", name):
        raise ValueError

    return DatabaseTarget(unquote(url.hostname), url.port or 5432, name)


def check_targets(beta_file, production_file):
    try:
        beta = database_target(beta_file)
        production = database_target(production_file)
    except (OSError, ValueError):
        sys.exit("Cannot identify both database targets. Stopping before migration.")

    if beta == production:
        sys.exit("Beta and production use the same PostgreSQL host, port and database. Migration blocked.")

    # Different hosts or ports can be aliases for the same PostgreSQL database.
    if beta.name == production.name:
        sys.exit("The endpoints differ but the database names match. Verify isolation before migrating.")

    print("Beta and production have distinct database names.")


if __name__ == "__main__":
    check_targets(*sys.argv[1:])
