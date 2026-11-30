#!/usr/bin/env python3
"""Create the persistent replay deployment's private environment from its template."""
import os
from pathlib import Path
import secrets
import sys
import tempfile


def main():
    lines = Path(".env.example").read_text().splitlines()
    for key in ("FIN_DB_PASSWORD", "FIN_API_TOKEN"):
        field = key + "="
        if lines.count(field) != 1:
            raise ValueError(f".env.example must contain one empty {key} field")
        lines[lines.index(field)] = field + secrets.token_hex(32)

    # Publish a complete 0600 file without overwriting an existing deployment.
    with tempfile.NamedTemporaryFile(mode="w", dir=".", prefix=".env.") as private:
        private.write("\n".join(lines) + "\n")
        private.flush()
        os.link(private.name, ".env")
    print("Created .env for local replay.")


if __name__ == "__main__":
    try:
        main()
    except FileExistsError:
        sys.exit(".env already exists. Load the existing file for this deployment.")
    except (OSError, ValueError) as error:
        sys.exit(str(error))
