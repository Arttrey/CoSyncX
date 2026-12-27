"""Install the portable CoSyncX marketplace into a new private lab folder."""
import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import zipfile


def install(archive, destination, expected):
    if (not destination.is_absolute() or destination.resolve() != destination or
            destination.exists() or destination.is_symlink() or not destination.parent.is_dir()):
        raise ValueError('Choose a new absolute location with an existing parent')
    with archive.open('rb') as raw:
        if hashlib.file_digest(raw, 'sha256').hexdigest() != expected.lower():
            raise ValueError('Unexpected archive checksum')
        raw.seek(0)
        with zipfile.ZipFile(raw) as z, tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
            stage = Path(tmp)/'marketplace'
            stage.mkdir(mode=0o700)
            if sum(item.file_size for item in z.infolist()) > 16*1024*1024:
                raise ValueError('Unexpected size')
            for item in z.infolist():
                name = item.filename
                if ('\\' in name or ':' in name or any(k in ('','.','..') or k.endswith((' ','.'))
                        for k in name.split('/')) or not name.isascii()
                        or not (name == '.agents/plugins/marketplace.json' or name.startswith('plugins/cosyncx/'))):
                    raise ValueError('Unexpected archive path')
                target = stage / name
                target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
                with target.open('xb') as out:
                    out.write(z.read(item))
            plugin = stage/'plugins/cosyncx'
            manifest = json.loads((plugin/'.codex-plugin/plugin.json').read_bytes())
            if (manifest.get('name')!='cosyncx' or manifest.get('version')!='1.0.0-beta.4'
                    or not (stage/'.agents/plugins/marketplace.json').is_file()
                    or not (plugin/'hooks/hooks.json').is_file()
                    or not (plugin/'cosync_cli.py').is_file()):
                raise ValueError('Missing marketplace files or wrong version')
            destination.mkdir(mode=0o700)
            stage.rename(destination/'marketplace')
    return destination/'marketplace'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive',type=Path)
    parser.add_argument('--destination',required=True,type=Path)
    parser.add_argument('--sha256',required=True,help='Expected digest from a trusted source')
    args=parser.parse_args()
    install(args.archive,args.destination,args.sha256)
    print('Portable marketplace ready. Host registration and configuration are separate.')
