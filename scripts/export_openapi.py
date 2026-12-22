"""Export the FastAPI OpenAPI schema to frontend/openapi.json.

The frontend generates TypeScript types from this file with openapi-typescript:

    cd frontend && npm run gen:api

Usage (from the repository root):

    uv run python scripts/export_openapi.py
"""

from __future__ import annotations

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.main import app  # noqa: E402

schema = app.openapi()

out = os.path.join(ROOT, "frontend", "openapi.json")
with open(out, "w", encoding="utf-8") as f:
    json.dump(schema, f, indent=2)
print(f"Wrote {out} ({len(schema.get('paths', {}))} paths)")
