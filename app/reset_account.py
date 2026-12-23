"""Remove the account of the web UI, for whoever forgot the password.

    docker exec xtreamfilter python -m app.reset_account

Works while the server runs. Every browser is signed out, and the next visit
creates a new account. Nothing else is touched.
"""
from __future__ import annotations

import os
import sys
from contextlib import closing

from app.database import DB_NAME, data_folder, db_connect


def main() -> int:
    db_path = os.path.join(data_folder(), DB_NAME)
    if not os.path.isfile(db_path):
        print(f"No database at {db_path}: set DATA_DIR to the data folder.", file=sys.stderr)
        return 1
    with closing(db_connect(db_path)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'users'").fetchone():
            print("There is no account yet.")
            return 0
        removed = conn.execute("DELETE FROM users").rowcount  # its sessions go with it
        conn.commit()
    if removed:
        print("The account is removed. Open XtreamFilter now to create a new one: the first visitor does.")
    else:
        print("There is no account yet.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
