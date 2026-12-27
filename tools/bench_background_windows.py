"""Measure the packaged Windows plugin with disposable roots and a stub loopback API."""
from pathlib import Path
import ctypes as c
from ctypes import wintypes as w
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PIN = 'd133a61401cf1c9a05067727d28172095c965afa568106fc6b5b9d5edf17d476'


class Counters(c.Structure):
    _fields_ = [('size', w.DWORD), ('faults', w.DWORD), ('peak', c.c_size_t),
                ('rest', c.c_size_t * 7)]


def metrics(proc, started):
    handle = w.HANDLE(int(proc._handle))
    times = [c.c_ulonglong() for _ in range(4)]
    if not c.windll.kernel32.GetProcessTimes(handle, *(c.byref(x) for x in times)):
        raise c.WinError()
    info = Counters()
    if not c.windll.psapi.GetProcessMemoryInfo(handle, c.byref(info), c.sizeof(info)):
        raise c.WinError()
    assert info.peak and proc.returncode == 0
    return dict(elapsed_ms=round((time.monotonic()-started)*1000),
                process_ms=round((times[1].value-times[0].value)/10000, 1),
                cpu_ms=round((times[2].value+times[3].value)/10000, 2),
                peak_ws_mib=round(info.peak/2**20, 2))


def run(root):
    package=ROOT/'dist/cosyncx-lab-1.0.0-beta.3.zip'
    if hashlib.sha256(package.read_bytes()).hexdigest()!=PIN:
        raise ValueError('Wrong package')
    with zipfile.ZipFile(package) as archive:
        archive.extractall(root)
    plugin=root/'plugins/cosyncx'
    if sys.argv[1:]==['--candidate']:
        (plugin/'cosync_hook.py').write_bytes((ROOT/'src/cosync_hook.py').read_bytes())
    elif sys.argv[1:]:
        raise ValueError('Use --candidate or no options')
    data,profile,exchange,work=[root/name for name in ('data','profile','exchange','project')]
    for path in (data,profile/'sessions',exchange/'sessions',work):
        path.mkdir(parents=True)
    env={k:v for k,v in os.environ.items() if k.upper() in ('SYSTEMROOT','WINDIR','PATH','PATHEXT','COMSPEC','SYSTEMDRIVE')}
    for key in ('HOME','USERPROFILE','TEMP','TMP','APPDATA','LOCALAPPDATA'):
        env[key]=str(root)
    env.update(PLUGIN_DATA=str(data),PLUGIN_ROOT=str(plugin),CODEX_HOME=str(profile))
    manifest=json.loads((plugin/'hooks/hooks.json').read_bytes())['hooks']
    xml=root/'mock.xml'
    xml.write_text('<configuration><gui><apikey>testkey123</apikey></gui></configuration>')
    connected=True
    calls=0

    class Api(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass

        def do_GET(self):
            nonlocal calls
            calls+=1
            responses={'config/folders/chat':dict(id='chat',path=str(exchange/'sessions'),
                type='receiveonly',devices=[dict(deviceID='local'),dict(deviceID='hub',encryptionPassword='mock')]),
                'system/status':dict(myID='local'),
                'system/connections':dict(connections={'hub':dict(connected=connected)}),
                'db/completion':dict(remoteState='valid' if connected else 'unknown'),
                'db/status':dict(state='idle',remoteSequence={'hub':1},sequence=1,needFiles=0,
                                 needDirectories=0,needSymlinks=0,needDeletes=0,errors=0,pullErrors=0)}
            payload=json.dumps(responses[self.path.split('?')[0].removeprefix('/rest/')]).encode()
            self.send_response(200)
            self.send_header('Content-Length',str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with HTTPServer(('127.0.0.1',0),Api) as server:
        threading.Thread(target=server.serve_forever,daemon=True).start()
        cfg=dict(mode='handoff',transfer='receive',profile=str(profile),exchange=str(exchange),
                 local_root=str(work),remote_roots=['/synthetic'],peer='hub',folder='chat',
                 url=f'http://127.0.0.1:{server.server_port}',syncthing_config=str(xml),codex=sys.executable)
        (data/'config.json').write_text(json.dumps(cfg))
        def measure(event,index,expect):
            before=calls
            cmd=manifest[event][0]['hooks'][index]['commandWindows']
            started=time.monotonic()
            with subprocess.Popen(cmd,cwd=work,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as proc:
                try:
                    out,err=proc.communicate(json.dumps(dict(hook_event_name=event)).encode(),timeout=85)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
                result=metrics(proc,started)
            if expect=='context':
                assert 'hookSpecificOutput' in json.loads(out) and calls==before
            else:
                status=json.loads((data/'restore-status.json').read_bytes())
                if status['state']!=expect or calls==before or b'unavailable' in out:
                    raise RuntimeError((status['state'],calls-before,out,err))
            print(json.dumps(dict(event=event,state=expect,requests=calls-before,**result)),flush=True)
        try:
            measure('SessionStart',0,'context')
            measure('SessionStart',-1,'COMPLETE')
            for _ in range(3):
                measure('UserPromptSubmit',-1,'COMPLETE')
            connected=False
            measure('UserPromptSubmit',-1,'PENDING')
            connected=True
            measure('UserPromptSubmit',-1,'COMPLETE')
        finally:
            server.shutdown()


if __name__=='__main__':
    if not __debug__ or sys.platform!='win32':
        raise RuntimeError('Run standard Windows Python')
    with tempfile.TemporaryDirectory(dir=ROOT,prefix='mock-background-') as name:
        run(Path(name).resolve(strict=True))
