"""Control the optional third endpoint through a restricted loopback SSH forward."""
import base64
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

from check import BASE, response
from third_client import PIN, validate_host, validate_receipt


def write_record(proc,record):
    proc.stdin.write(json.dumps(record)+'\n')
    proc.stdin.flush()


@contextlib.contextmanager
def endpoint(args,hub_link):
    if sys.platform!='win32':
        raise RuntimeError('Run the controller on Windows')
    script=BASE/'third_client.py'
    if args.rehearse:
        command=[sys.executable,'-I','-B','-u',str(script)]
        port=hub_link
        expected='Windows rehearsal'
    else:
        target=validate_host(args.mac)
        port=49152+secrets.randbelow(16384)
        command=['ssh','-F',os.devnull,'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes',
                 '-o','UpdateHostKeys=no','-o','ForwardAgent=no','-o','ConnectTimeout=10',
                 '-o','ServerAliveInterval=10','-o','ExitOnForwardFailure=yes',
                 '-R',f'127.0.0.1:{port}:127.0.0.1:{hub_link}']
        if args.mac_identity:
            command.extend(['-o','IdentitiesOnly=yes','-i',str(args.mac_identity.resolve(strict=True))])
        command.extend([target,"PATH=/opt/homebrew/bin:/usr/local/bin:$PATH python3 -I -B -u -c 'import sys;exec(sys.stdin.readline())'"])
        expected='macOS'
    proc=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,encoding='utf8')
    try:
        if not args.rehearse:
            src=script.read_text(encoding='utf8')
            proc.stdin.write("exec("+repr(src+"\nmain(False)")+",{'__name__':'endpoint'})\n")
        package=(BASE.parent/'dist/cosyncx-lab-1.0.0-beta.3.zip').read_bytes()
        assert hashlib.sha256(package).hexdigest()==PIN
        write_record(proc,dict(zip=base64.b64encode(package).decode()))
        info=json.loads(response(proc,45))
        assert info['mode']==expected and info['device'] and info['work']
        print('Third endpoint:',expected,info['codex'],info['engine'],flush=True)
        yield proc,info,port
        proc.stdin.write('finish\n')
        proc.stdin.flush()
        assert json.loads(response(proc,30))=={'cleaned':True}
        assert proc.wait(timeout=20)==0
    finally:
        if proc.poll() is None:
            proc.stdin.close()
            try:
                proc.wait(timeout=105)
            except subprocess.TimeoutExpired:
                proc.terminate()
                proc.wait(timeout=10)


def forward(args,hub,hub_link,windows_id,linux_id,peer,password,work,linux_work,
            back,parent,child,title,settled,disconnected,inspect,wait):
    assert disconnected(windows_id) and disconnected(linux_id)
    previous=hashlib.sha256(back.read_bytes()).hexdigest()
    before=hub._get('db/status?folder=chat')['sequence']
    started=time.monotonic()
    with endpoint(args,hub_link) as (proc,info,port):
        identity=info['device']
        assert len({identity,windows_id,linux_id,peer})==4
        device=hub._get('config/defaults/device')
        device.update(deviceID=identity,name='Third client',addresses=['dynamic'])
        hub._post('config/devices',device)
        share=hub._get('config/folders/chat')
        assert share['type']=='receiveencrypted'
        devices=share['devices']+[dict(deviceID=identity)]
        hub._patch('config/folders/chat',{'devices':devices})
        observed=hub._get('config/folders/chat')
        assert observed['type']=='receiveencrypted'
        assert {d['deviceID'] for d in observed['devices']}=={peer,windows_id,linux_id,identity}
        assert not any(d.get('encryptionPassword') for d in observed['devices'])
        size=inspect()['vault']['size']
        write_record(proc,dict(peer=peer,link=port,password=password,roots=[str(work),linux_work],
                               title=title,parent=parent,child=child,digest=previous))
        receipt=json.loads(response(proc,140))
        validate_receipt(receipt,previous)
        wait(lambda:settled(before) and inspect()['vault']['size']>size,45)
        assert disconnected(linux_id) and disconnected(windows_id)
        hub._patch('config/devices/'+identity,{'paused':True})
        wait(lambda:disconnected(identity))
        assert inspect()['vault']['clear_markers']==0
    print('Third endpoint verified and disconnected, ms',round(1000*(time.monotonic()-started)),flush=True)
    return dict(op='receive',digest=receipt['digest'],third_root=info['work'],marker=receipt['marker'])
