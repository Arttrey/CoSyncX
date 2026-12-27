"""Check the portable installer in disposable directories only."""
import hashlib
from pathlib import Path
import tempfile
import unittest
import zipfile
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
try:
    from install_lab import install
    from build_codex_plugin import build
finally:
    sys.path.pop(0)


class InstallerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.dest = self.root/'new'
        self.archive = self.root/'test.zip'

    def test_isolated_marketplace_matches_and_cannot_overwrite(self):
        market = self.root/'market'
        build(market)
        paths = {f.relative_to(market).as_posix():f for f in market.rglob('*') if f.is_file()}
        with zipfile.ZipFile(self.archive,'x') as out:
            for name,path in paths.items():
                out.write(path,name)
        expected = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        with self.assertRaises(ValueError):
            install(self.archive,self.dest,'0'*64)
        self.assertFalse(self.dest.exists())
        result = install(self.archive,self.dest,expected)
        for name,path in paths.items():
            self.assertEqual(path.read_bytes(),(result/name).read_bytes())
        with self.assertRaises(ValueError):
            install(self.archive,self.dest,expected)

    def test_archive_cannot_escape(self):
        with zipfile.ZipFile(self.archive,'x') as out:
            out.writestr('plugins/cosyncx/../../../bad','bad')
        with self.assertRaises(ValueError):
            install(self.archive,self.dest,hashlib.sha256(self.archive.read_bytes()).hexdigest())
        self.assertFalse(self.dest.exists())
        self.assertFalse((self.root/'bad').exists())
