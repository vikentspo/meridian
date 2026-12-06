"""Guards against accidental secrets in the tree that will be published."""

from __future__ import annotations

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
SKIP = {".git", ".venv", "var", "__pycache__", "src/meridian.egg-info"}
# Pieces stay split so this file does not contain the tokens it searches for.
FORBIDDEN = tuple("".join(parts) for parts in (
    ("gh", "p_"),
    ("github_", "pat_"),
    ("xox", "b-"),
    ("xox", "p-"),
    ("AK", "IA"),
    ("BEGIN ", "PRIVATE"),
    ("BEGIN ", "RSA"),
))
ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")


class PublicSurfaceTests(unittest.TestCase):
    def test_tree_has_no_obvious_secrets_or_live_addresses(self):
        offenders = []
        for path in ROOT.rglob("*"):
            if not path.is_file():
                continue
            if any(part in SKIP or part.endswith(".egg-info") for part in path.parts):
                continue
            if path.suffix in {".png", ".jpg", ".jpeg", ".gif", ".webp", ".sqlite"}:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            for token in FORBIDDEN:
                if token in text:
                    offenders.append(f"{path}: {token}")
            if ADDRESS.search(text):
                offenders.append(f"{path}: hex address")
        self.assertEqual(offenders, [])


if __name__ == "__main__":
    unittest.main()
