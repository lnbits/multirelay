"""Build a reproducible runtime-only LNbits extension archive."""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

root = Path(__file__).resolve().parents[1]
dist = root / "dist"
dist.mkdir(exist_ok=True)
paths = [root / "config.json", root / "openapi.json", root / "LICENSE"]
for directory in ("static", "storage", "ui", "wasm"):
    paths.extend(p for p in (root / directory).rglob("*") if p.is_file())
with ZipFile(dist / "multirelay.zip", "w") as archive:
    for path in sorted(paths):
        info = ZipInfo(f"multirelay/{path.relative_to(root).as_posix()}")
        info.external_attr = 0o100644 << 16
        archive.writestr(info, path.read_bytes(), compress_type=ZIP_DEFLATED)
