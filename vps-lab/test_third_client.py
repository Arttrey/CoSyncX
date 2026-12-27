"""Control checks for the Beta.3 three-endpoint lab."""
import unittest
import os
import tempfile
from pathlib import Path
from third_client import verified_rollout
from third_client import validate_host, validate_receipt, validate_platform

class TargetChecks(unittest.TestCase):
    def test_windows_rehearsal_cannot_count_as_mac(self):
        with self.assertRaises(ValueError):
            validate_platform('win32','Windows','Windows',False)
        with self.assertRaises(ValueError):
            validate_platform('darwin','Darwin','Linux',False)
        with self.assertRaises(ValueError):
            validate_platform('darwin','Darwin','Darwin',True)
        self.assertEqual(validate_platform('darwin','Darwin','Darwin',False),'macOS')
        self.assertEqual(validate_platform('win32','Windows','Windows',True),'Windows rehearsal')

    def test_no_root_or_ssh_options_for_mac(self):
        for target in ['root@localhost','host','lab@-unsafe','-oProxyCommand@local','a@b c','a@b;sh']:
            with self.assertRaises(ValueError):
                validate_host(target)
        self.assertEqual(validate_host('lab@host.local'),'lab@host.local')

    def test_rollout_must_be_the_indexed_file(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as temp:
            root=Path(temp).resolve()
            (root/'sessions').mkdir()
            parent='12345678-1234-1234-1234-123456789012'
            target=root/'sessions'/f'rollout-2026-01-01T00-00-00-{parent}.jsonl'
            target.touch()
            other=root/'other'
            other.touch()
            self.assertEqual(verified_rollout(root,parent,str(target)),target)
            if os.name=='nt':
                prefix=chr(92)*2+'?'+chr(92)
                self.assertEqual(verified_rollout(root,parent,prefix+str(target)),target)
            with self.assertRaises(ValueError):
                verified_rollout(root,parent,str(other))

    def test_require_fresh_index_and_distinct_publication(self):
        original='0'*64
        valid=dict(digest='f'*64,marker='third-'+('a'*24),indexed=2,
                   repeated=True,edge=True,only_hub=True,workdir=True)
        validate_receipt(valid,original)
        for key in valid:
            for replacement in [None,False,original,1]:
                with self.subTest(key=key,replacement=replacement),self.assertRaises(ValueError):
                    validate_receipt(dict(valid,**{key:replacement}),original)

if __name__=='__main__':
    unittest.main()
