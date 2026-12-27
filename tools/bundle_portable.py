"""Bundle the native companion and the portable Codex marketplace together."""
import hashlib
from pathlib import Path
import json
import shutil
import tempfile
import zipfile

from build_codex_plugin import build
from build_portable import host_target

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'dist'


def bundle():
    system, arch = host_target()
    binary = 'cosyncx.exe' if system == 'windows' else 'cosyncx'
    with tempfile.TemporaryDirectory(dir=OUT) as directory:
        stage = Path(directory)
        plugin = build(stage / 'marketplace')
        version = json.loads((plugin / 'plugin.json').read_bytes())['version']
        name = f'CoSyncX-{version}-{system}-{arch}'
        for file in (binary, 'LICENSE', 'SYNCTHING-LICENSE.txt'):
            shutil.copyfile(OUT / 'cosyncx' / file, stage / file)
        shutil.copyfile(ROOT / 'docs' / 'BETA_1.0_4.md', stage / 'README.md')
        path = OUT / (name + '.zip')
        with zipfile.ZipFile(path, 'x') as archive:
            for file in sorted(stage.rglob('*')):
                if file.is_file():
                    relative = file.relative_to(stage).as_posix()
                    entry = zipfile.ZipInfo(name + '/' + relative, (2026, 12, 27, 0, 0, 0))
                    entry.create_system = 3
                    entry.external_attr = (0o100755 if relative == binary else 0o100644) << 16
                    entry.compress_type = zipfile.ZIP_DEFLATED
                    archive.writestr(entry, file.read_bytes())
        with zipfile.ZipFile(path) as archive:
            assert archive.testzip() is None
            assert archive.read(name + '/' + binary) == (stage / binary).read_bytes()
            assert archive.read(name + '/marketplace/plugins/cosyncx/plugin.json') == (plugin/'plugin.json').read_bytes()
        print(hashlib.sha256(path.read_bytes()).hexdigest(), path.name)


if __name__ == '__main__':
    bundle()
