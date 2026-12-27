"""Synthetic benchmark in a fresh process. No profile or network required."""
from pathlib import Path
import ctypes
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import cosync_message_policy as policy
import cosync_publish_chat as chat


def peak_mib():
    if os.name == 'nt':
        class Counters(ctypes.Structure):
            _fields_ = [('size', ctypes.c_ulong), ('faults', ctypes.c_ulong),
                        ('peak', ctypes.c_size_t), ('padding', ctypes.c_size_t * 7)]
        info = Counters()
        if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1), ctypes.byref(info), ctypes.sizeof(info)):
            raise ctypes.WinError()
        return info.peak / (1024 ** 2)
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024 ** (2 if sys.platform == 'darwin' else 1))


def benchmark(count, mode):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        src, dst, state = (root / name for name in ('src', 'dst', 'state'))
        for folder in (src, dst, state):
            folder.mkdir(mode=0o700)
        identity = '019b0000-0000-7000-8000-000000000001'
        name = f'rollout-2026-01-01T00-00-00-{identity}.jsonl'
        a, b = src / name, dst / name
        with a.open('wb') as left, b.open('wb') as right:
            for i in range(count + 2):
                record = ({'type': 'session_meta', 'payload': {'id': identity}} if not i else
                          {'type': 'event_msg', 'payload': {'type': 'user_message', 'message': str(i) + 'x'*160}})
                line = (json.dumps(record) + '\n').encode()
                left.write(line)
                if i <= count:
                    right.write(line)
        start = time.perf_counter()
        if mode == 'compare':
            result = policy.choose(a, b, '/a', '/b')
        elif mode == 'publish':
            result = chat.publish(a, b, state, replace_initial=True, prefer_more=True, path_roots=('/a', '/b'))
        else:
            raise ValueError(mode)
        print(mode, count, result, round(time.perf_counter() - start, 3), 'sec',
              round(peak_mib(), 1), 'MiB peak')


if __name__ == '__main__':
    benchmark(int(sys.argv[1]), sys.argv[2])
