import hashlib
import json
import shutil
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "sources.json"
DATA = ROOT / "data"


class LoadError(ValueError):
    """An input or reconciliation check prevented publication."""


def read_manifest(path: Path = MANIFEST) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def verify(path: Path, expected: str) -> None:
    with path.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != expected:
        raise LoadError(f"SHA-256 mismatch for {path.name}: expected {expected}, got {actual}")


def obtain_raw(raw_dir: Path, entry: dict, *, offline: bool) -> Path:
    path = raw_dir / entry["file"]
    if path.exists() or offline:
        verify(path, entry["sha256"])
        return path

    raw_dir.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=raw_dir, suffix=".part", delete=False) as temp:
        partial = Path(temp.name)
    try:
        with urlopen(entry["url"], timeout=90) as response, partial.open("wb") as output:
            shutil.copyfileobj(response, output)
        verify(partial, entry["sha256"])
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)
    return path
