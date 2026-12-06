"""
Pre-commit check: relative links in README.md and docs/ must point to files
that exist (docs/governance/decisions/0012). Web links and #anchors within
the same page are not checked.
"""

import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
LINK = re.compile(r"\]\(([^)\s]+)\)")


def broken_links() -> list[str]:
    broken = []
    pages = [REPO_ROOT / "README.md", *sorted((REPO_ROOT / "docs").rglob("*.md"))]
    for page in pages:
        for target in LINK.findall(page.read_text()):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            path = target.split("#", 1)[0]
            if not (page.parent / path).exists():
                broken.append(f"{page.relative_to(REPO_ROOT)}: {target}")
    return broken


if __name__ == "__main__":
    broken = broken_links()
    for link in broken:
        print(f"broken link: {link}")
    sys.exit(1 if broken else 0)
