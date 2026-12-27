"""Checks the links between the documents: every file, wiki page, and heading that one names exists.

    python3 -I .github/scripts/links.py

Links to other sites are not followed. In wiki/, a link names a page without its ending.
"""

from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
WIKI = "https://github.com/eneskemalergin/zparq/wiki"
BLOB = "https://github.com/eneskemalergin/zparq/blob/main/"


def prose(path):
    """The text of a page without its code."""
    return re.sub(r"`[^`\n]*`", "", re.sub(r"^```.*?^```", "", path.read_text(), flags=re.S | re.M))


def anchors(path):
    """The anchors that GitHub gives the headings of a page."""
    headings = re.findall(r"^#+ (.+)$", re.sub(r"^```.*?^```", "", path.read_text(), flags=re.S | re.M), re.M)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).strip().replace(" ", "-") for heading in headings}


def target(page, link):
    """The file that a link names, or None when it leaves the repository."""
    if link.startswith(WIKI):
        return ROOT / "wiki" / f"{link.removeprefix(WIKI).strip('/') or 'Home'}.md"
    if link.startswith(BLOB):
        return ROOT / link.removeprefix(BLOB)
    if re.match(r"[a-z]+:", link):
        return None
    if not link:
        return page
    return page.parent / (link if page.parent.name != "wiki" or "/" in link else f"{link}.md")


def main():
    pages = [ROOT / name for name in subprocess.run(["git", "ls-files", "*.md"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()]
    broken = links = 0
    for page in pages:
        text = prose(page)
        for link in re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(r'(?:href|src|srcset)="([^"]+)"', text):
            name, _, anchor = link.partition("#")
            file = target(page, name)
            if file is None:
                continue
            links += 1
            if not file.exists() or anchor and file.suffix == ".md" and anchor not in anchors(file):
                broken += 1
                print(f"::error file={page.relative_to(ROOT)}::broken link: {link}")
    print(f"{len(pages)} documents, {links} links, {broken} broken")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
