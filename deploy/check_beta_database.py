from pathlib import Path
import re
import sys
from urllib.parse import parse_qsl, unquote, urlsplit


def database_name(path):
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

    # A query parameter can override the database selected by the URL path.
    if any(key.lower() in {"database", "dbname", "service"} for key, _ in parse_qsl(url.query)):
        raise ValueError

    name = unquote(url.path[1:])
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,62}", name):
        raise ValueError

    return name


def check_targets(beta_file, production_file):
    try:
        beta = database_name(beta_file)
        production = database_name(production_file)
    except (OSError, ValueError):
        sys.exit("Cannot identify both database targets. Stopping before migration.")

    # Different hostnames alone can point at the same PostgreSQL cluster.
    if beta == production:
        sys.exit("Beta and production use the same database name. Verify isolation before migrating.")

    print("Beta and production have distinct database names.")


if __name__ == "__main__":
    check_targets(*sys.argv[1:])
