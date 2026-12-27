"""Rebuild the audited lab archives using the frozen source inventory."""
import hashlib
import json
from pathlib import Path
import tempfile
import zipfile

from build_codex_plugin import build

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'dist'
STEM = 'cosyncx-lab-1.0.0-beta.4'
REPORT = 'docs/BETA_1.0_4.json'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def inventory():
    manifest = json.loads((ROOT / REPORT).read_bytes())
    sources = {}
    for name, expected in manifest['source_sha256'].items():
        path = ROOT / name
        if (not path.resolve(strict=True).is_relative_to(ROOT) or path.resolve() != path
                or path.relative_to(ROOT).as_posix() != name or digest(path) != expected):
            raise ValueError('Unexpected source file: ' + name)
        sources[name] = path
    sources[REPORT] = ROOT / REPORT
    return sources


def archive(target, files):
    with zipfile.ZipFile(target, 'x') as out:
        for name, path in sorted(files.items()):
            info = zipfile.ZipInfo(name, date_time=(2026, 12, 27, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            out.writestr(info, path.read_bytes())
    with zipfile.ZipFile(target) as packed:
        if packed.testzip() is not None or any(packed.read(n) != f.read_bytes() for n, f in files.items()):
            raise ValueError('Archive verification failed')
    print(target.name, len(files), target.stat().st_size)
    return digest(target) + '  ' + target.name


def package():
    OUT.mkdir(exist_ok=True)
    sources = inventory()
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        stage = Path(tmp)
        market = stage / STEM
        build(market)
        files = {f.relative_to(market).as_posix(): f for f in market.rglob('*') if f.is_file()}
        if (OUT / STEM).exists():
            for name, path in files.items():
                if digest(OUT / STEM / name) != digest(path):
                    raise ValueError('Build mismatch: ' + name)
        names = [STEM + suffix for suffix in ('.zip', '-source.zip', '-SHA256.txt')]
        lines = [archive(stage / names[0], files), archive(stage / names[1], sources)]
        (stage / names[2]).write_text('\n'.join(lines) + '\n', encoding='ascii', newline='\n')
        for name in names:
            if (OUT / name).exists() and digest(OUT / name) != digest(stage / name):
                raise FileExistsError('Refusing to overwrite ' + name)
        for name in names:
            if not (OUT / name).exists():
                with (OUT / name).open('xb') as out:
                    out.write((stage / name).read_bytes())
            if digest(OUT / name) != digest(stage / name):
                raise ValueError('Final copy failed')
        print(*lines, sep='\n')


if __name__ == '__main__':
    package()
