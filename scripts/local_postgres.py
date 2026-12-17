#!/usr/bin/env python3
"""Start a local PostgreSQL server without Docker or system packages.

Uses the ``pgserver`` wheel, which bundles PostgreSQL binaries. The server keeps
running after this script exits, and its socket DSN is written to
``.local/database_url`` for the producer, consumer, dashboard and tests.
"""

from __future__ import annotations

from pathlib import Path

import pgserver

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    pgdata = ROOT / ".local" / "pgdata"
    pgdata.parent.mkdir(parents=True, exist_ok=True)
    server = pgserver.get_server(pgdata, cleanup_mode=None)
    dsn = server.get_uri()
    dsn_file = ROOT / ".local" / "database_url"
    dsn_file.write_text(dsn + "\n", encoding="utf-8")

    print(f"Local PostgreSQL is running (pid {server.get_pid()}).")
    print(f"DSN saved to {dsn_file.relative_to(ROOT)}")
    print('Run: export DATABASE_URL="$(cat .local/database_url)"')
    print("The server keeps running after this script exits.")


if __name__ == "__main__":
    main()
