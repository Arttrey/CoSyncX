"""VPS probe invoked over stdin. Owns only a unique temporary Syncthing service."""
import json, os, select, shutil, subprocess, sys, tempfile, time
from pathlib import Path

worker = r"""
import json, os, socket, subprocess, sys
from pathlib import Path
import xml.etree.ElementTree as ET
root = Path(os.environ['RUNTIME_DIRECTORY'])
os.chdir(root)
os.environ['HOME'] = str(root)
binary = sys.argv[1]
for name in ('vault','project'):
    (root/name).mkdir(mode=0o700)
home = root/'temporary'
home.mkdir(mode=0o700)
subprocess.run([binary,'generate','--home',str(home),'--no-port-probing'],check=True,stdout=subprocess.DEVNULL)
path=home/'config.xml'
doc=ET.parse(path)
options=doc.find('options')
for f in doc.findall('folder'):
    doc.getroot().remove(f)
for k in ('globalAnnounceEnabled','localAnnounceEnabled','relaysEnabled','natEnabled','startBrowser'):
    options.find(k).text='false'
options.find('urAccepted').text='-1'
for node in options.findall('listenAddress')[1:]:
    options.remove(node)
with socket.socket() as a,socket.socket() as b:
    a.bind(('127.0.0.1',0))
    b.bind(('127.0.0.1',0))
    api,link=a.getsockname()[1],b.getsockname()[1]
    doc.find('gui/address').text='127.0.0.1:'+str(api)
    options.find('listenAddress').text='tcp://127.0.0.1:'+str(link)
    doc.write(path,encoding='utf-8',xml_declaration=True)
    print(json.dumps(dict(api=api,link=link,key=doc.findtext('gui/apikey'),root=str(root))),flush=True)
os.dup2(os.open(os.devnull,os.O_WRONLY),1)
os.dup2(1,2)
os.execv(binary,[binary,'serve','--home',str(home),'--no-browser','--no-upgrade','--no-restart','--log-file=-'])
"""

def inspect(root):
    results={}
    for name in ('vault','project'):
        folder=root/name
        files=[f for f in folder.rglob('*') if f.is_file() and not f.is_symlink() and '.stfolder' not in f.parts]
        markers=[b'test prompt',b'reply back',b'child reply',b'Lab title',b'synthetic==1',b'synthetic private marker']
        hits=0
        for f in files:
            if not f.resolve().is_relative_to(folder) or f.stat().st_size>16*1024*1024:
                raise RuntimeError('invalid test file')
            raw=f.read_bytes()
            hits+=int(any(x in raw for x in markers))
        results[name]=dict(files=len(files),size=sum(f.stat().st_size for f in files),
            clear_markers=hits,encrypted_names=sum('.syncthing-enc/' in f.as_posix() for f in files))
    return results

pid=subprocess.check_output(['pgrep','-xo','syncthing'],text=True).strip()
proc=Path('/proc')/pid
assert 'kubepods' in (proc/'cgroup').read_text() and os.readlink(proc/'exe')=='/bin/syncthing'
with tempfile.TemporaryDirectory(dir='/var/tmp',prefix='CoSyncX-Lab-') as name:
    prefix=Path(name)
    binary=prefix/'syncthing'
    shutil.copyfile(proc/'exe',binary)
    binary.chmod(0o555)
    prefix.chmod(0o755)
    unit=prefix.name
    root=Path('/run')/unit
    assert not root.exists()
    props=['DynamicUser=yes','RuntimeDirectory='+unit,'RuntimeDirectoryMode=0700',
           'RuntimeMaxSec=360','NoNewPrivileges=yes','MemoryMax=384M','CPUQuota=70%',
           'TimeoutStopSec=10','PrivateTmp=yes','BindReadOnlyPaths='+str(prefix),'ProtectHome=yes','ProtectSystem=strict',
           'IPAddressDeny=any','IPAddressAllow=localhost','RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX AF_NETLINK']
    args=['systemd-run','--unit='+unit,'--quiet','--collect','--pipe','--wait']
    p=subprocess.Popen(args+['--property='+v for v in props]+['/usr/bin/python3','-u','-c',worker,str(binary)],
                       stdin=subprocess.DEVNULL,stderr=sys.stderr,stdout=subprocess.PIPE,text=True)
    try:
        if not select.select([p.stdout],[],[],25)[0]:
            raise TimeoutError('hub startup')
        msg=json.loads(p.stdout.readline())
        assert msg['root']==str(root)
        print(json.dumps(msg),flush=True)
        deadline=time.monotonic()+330
        while p.poll() is None and time.monotonic()<deadline:
            if not select.select([sys.stdin],[],[],2)[0]:
                continue
            command=sys.stdin.readline().strip()
            if command!='inspect':
                break
            print(json.dumps(inspect(root)),flush=True)
    finally:
        if p.poll() is None:
            subprocess.run(['systemctl','stop',unit+'.service'],stdout=subprocess.DEVNULL,timeout=22)
        p.wait(timeout=15)
        assert not root.exists()
assert not prefix.exists()
print('isolated hub removed',flush=True)
