"""The account that protects the web UI, and the browsers signed in to it."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import secrets
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime

from app.database import db_connect

#: A browser stays signed in this long after its last visit.
SESSION_SECONDS = 30 * 24 * 3600
# Its end is moved once a day at most, not at every page.
_RENEW_AFTER_SECONDS = 24 * 3600

# After this many wrong passwords in a row, an address has to wait.
_MAX_FAILURES = 5
_WAIT_SECONDS = 60

# Cost of scrypt: 16 MB of memory, and a fraction of a second.
_N, _R, _P = 2**14, 8, 5


def _scrypt(password: str, salt: bytes, n: int, r: int, p: int) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=n, r=r, p=p)


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    return f"scrypt${_N}${_R}${_P}${salt.hex()}${_scrypt(password, salt, _N, _R, _P).hex()}"


def password_matches(password: str, stored: str) -> bool:
    _, n, r, p, salt, expected = stored.split("$")
    found = _scrypt(password, bytes.fromhex(salt), int(n), int(r), int(p))
    return hmac.compare_digest(found, bytes.fromhex(expected))


def _token_hash(token: str) -> str:
    # Tokens are long and random: a plain hash is enough to keep them out of the database.
    return hashlib.sha256(token.encode()).hexdigest()


def _normalise(email: str) -> str:
    return email.strip().lower()


@dataclass(frozen=True)
class Session:
    email: str
    expires_at: int


class AuthService:
    """Reads the database each time, so that ``app.reset_account`` works while the server runs."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        #: Passwords are checked one at a time: many at once would fill the memory.
        self.checking = asyncio.Lock()
        # Address -> wrong passwords in a row, and when they are forgotten.
        self._failures: dict[str, tuple[int, float]] = {}

    # ---- Account ----

    def has_account(self) -> bool:
        with closing(db_connect(self.db_path)) as conn:
            return conn.execute("SELECT EXISTS(SELECT 1 FROM users)").fetchone()[0] == 1

    def create_account(self, email: str, password: str) -> bool:
        """Create the only account. False when there is one already."""
        password_hash = hash_password(password)
        with closing(db_connect(self.db_path)) as conn:
            # One statement: of two people who create it together, only one succeeds.
            created = conn.execute(
                "INSERT INTO users (email, password_hash, created_at) "
                "SELECT ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM users)",
                (_normalise(email), password_hash, datetime.now(UTC).isoformat()),
            ).rowcount
            conn.commit()
        return created == 1

    def password_is_right(self, email: str, password: str) -> bool:
        with closing(db_connect(self.db_path)) as conn:
            row = conn.execute("SELECT password_hash FROM users WHERE email = ?", (_normalise(email),)).fetchone()
        if row is None:
            hash_password(password)  # as slow as a wrong password: the time must not tell which emails exist
            return False
        return password_matches(password, row["password_hash"])

    # ---- Wrong passwords ----

    def seconds_to_wait(self, address: str) -> int:
        """How long *address* must wait before another try, 0 when it can try now."""
        failures, until = self._failures.get(address, (0, 0.0))
        return max(0, round(until - time.monotonic() + 0.5)) if failures >= _MAX_FAILURES else 0

    def note_failure(self, address: str) -> None:
        now = time.monotonic()
        self._failures = {known: entry for known, entry in self._failures.items() if entry[1] > now}
        failures, _ = self._failures.get(address, (0, 0.0))
        self._failures[address] = (failures + 1, now + _WAIT_SECONDS)

    def forget_failures(self, address: str) -> None:
        self._failures.pop(address, None)

    # ---- Sessions ----

    def open_session(self, email: str) -> str:
        """Sign a browser in. Returns the token to keep in its cookie."""
        token = secrets.token_urlsafe(32)
        now = int(time.time())
        with closing(db_connect(self.db_path)) as conn:
            conn.execute("DELETE FROM sessions WHERE expires_at <= ?", (now,))
            conn.execute(
                "INSERT INTO sessions (token_hash, user_id, expires_at) SELECT ?, id, ? FROM users WHERE email = ?",
                (_token_hash(token), now + SESSION_SECONDS, _normalise(email)),
            )
            conn.commit()
        return token

    def session(self, token: str | None) -> Session | None:
        if not token:
            return None
        with closing(db_connect(self.db_path)) as conn:
            row = conn.execute(
                "SELECT users.email, sessions.expires_at FROM sessions JOIN users ON users.id = sessions.user_id "
                "WHERE token_hash = ? AND expires_at > ?",
                (_token_hash(token), int(time.time())),
            ).fetchone()
        return Session(row["email"], row["expires_at"]) if row else None

    def renew_session(self, token: str, session: Session) -> bool:
        """Move the end of the session. False when that was done lately."""
        expires_at = int(time.time()) + SESSION_SECONDS
        if expires_at - session.expires_at < _RENEW_AFTER_SECONDS:
            return False
        with closing(db_connect(self.db_path)) as conn:
            try:
                conn.execute(
                    "UPDATE sessions SET expires_at = ? WHERE token_hash = ?", (expires_at, _token_hash(token))
                )
                conn.commit()
            except sqlite3.OperationalError:
                return False  # the database is busy: the next visit does it
        return True

    def close_session(self, token: str) -> None:
        with closing(db_connect(self.db_path)) as conn:
            conn.execute("DELETE FROM sessions WHERE token_hash = ?", (_token_hash(token),))
            conn.commit()
