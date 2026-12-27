"""Read a lab-only bundle from SSH and pass it to a transient unprivileged user."""
import os, shutil, subprocess, sys, tempfile
from pathlib import Path

def temporary_codex(prefix):
    import base64, hashlib, tarfile, urllib.request
    url='https://registry.npmjs.org/@openai/codex/-/codex-0.180.0-alpha.5.1-linux-x64.tgz'
    integrity='RGTXHim36ObcUaJ/f/DQdER2dOrQN33z5sD7cDX8iLYWxozLGdDLfrjwNteX/YlUcWP6MVGyaMCiw5dr+fogIQ=='
    digest=hashlib.sha512()
    with tempfile.TemporaryFile(dir=prefix) as cache:
        with urllib.request.urlopen(url,timeout=35) as stream:
            if stream.geturl()!=url:
                raise RuntimeError('Unexpected URL')
            while block:=stream.read(1024*1024):
                if cache.tell()+len(block)>230*1024*1024:
                    raise RuntimeError('Oversize package')
                digest.update(block)
                cache.write(block)
        if digest.digest()!=base64.b64decode(integrity):
            raise RuntimeError('Package hash mismatch')
        cache.seek(0)
        with tarfile.open(fileobj=cache,mode='r|gz') as archive:
            for member in archive:
                if member.name=='package/vendor/x86_64-unknown-linux-musl/bin/codex' and member.isfile() and member.size<420*1024*1024:
                    exe=prefix/'codex'
                    with archive.extractfile(member) as src,exe.open('xb') as dest:
                        shutil.copyfileobj(src,dest)
                    exe.chmod(0o555)
                    return
            raise RuntimeError('Missing Codex executable')

pid = subprocess.check_output(['pgrep','-xo','syncthing'],text=True).strip()
proc = Path('/proc')/pid
if 'kubepods' not in (proc/'cgroup').read_text() or os.readlink(proc/'exe') != '/bin/syncthing':
    raise RuntimeError('Expected existing Syncthing executable unavailable')
with tempfile.TemporaryDirectory(dir='/var/tmp',prefix='CoSyncX-Lab-') as name:
    prefix = Path(name)
    binary = prefix/'syncthing'
    shutil.copyfile(proc/'exe',binary)
    binary.chmod(0o555)
    if use_codex:
        temporary_codex(prefix)
    prefix.chmod(0o755)
    unit = prefix.name
    root = Path('/run')/unit
    if root.exists():
        raise RuntimeError('Runtime path already present')
    props = ['DynamicUser=yes','RuntimeDirectory='+unit,'RuntimeDirectoryMode=0700',
             'RuntimeMaxSec=305','NoNewPrivileges=yes','MemoryMax=384M','CPUQuota=70%',
             'TimeoutStopSec=10','PrivateTmp=yes','BindReadOnlyPaths='+str(prefix),
             'ProtectHome=yes','ProtectSystem=strict','IPAddressDeny=any',
             'IPAddressAllow=localhost','RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX AF_NETLINK']
    args = ['systemd-run','--unit='+unit,'--quiet','--collect','--pipe','--wait']
    # Unpack only within the sandbox. Never unpack the incoming archive as root.
    loader = "import sys;print('client_ready',flush=True);exec(sys.stdin.readline())"
    result = subprocess.run(args+['--property='+v for v in props]+
                            ['/usr/bin/python3','-I','-B','-u','-c',loader,str(binary)])
    if root.exists():
        raise RuntimeError('Temporary service directory still exists')
if prefix.exists():
    raise RuntimeError('Temporary executable still exists')
print('linux_client_removed',flush=True)
sys.exit(result.returncode)
