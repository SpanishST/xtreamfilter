"""The account the tests sign in with."""

ACCOUNT = {"email": "me@example.com", "password": "correct horse"}


def sign_up(client) -> None:
    """Create the account of a new installation. The client keeps the cookie."""
    assert client.post("/api/auth/setup", json=ACCOUNT).status_code == 200
