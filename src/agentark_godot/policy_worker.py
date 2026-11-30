"""Trusted interpreter subprocess entry, never a native model-code execution host."""
import json
from pathlib import Path
import sys
# -I removes user/cwd imports; this is the fixed installed trusted kernel directory.
sys.path.insert(0,str(Path(__file__).resolve().parent))
from policy import compile_policy,run_policy,PolicyError,PolicyLimits
from numeric_json import parse_json, measure


def main():
    raw=sys.stdin.buffer.read(1_048_577)
    if len(raw)>1_048_576:
        return {'ok':False,'error':{'code':'worker_input_limit','phase':'transport'}}
    try:
        payload=parse_json(raw)
        if type(payload) is not dict or set(payload)!={'source','obs','memory','limits'}:
            raise ValueError()
        program=compile_policy(payload['source'],limits=PolicyLimits(**payload['limits']))
        result=run_policy(program,payload['obs'],payload['memory'])
        measure({'action': result.action, 'memory': result.memory})
        return {'ok':True,'action':result.action,'memory':result.memory,'source_sha256':result.source_sha256,'fuel_used':result.fuel_used,'language':result.language}
    except PolicyError as exc:
        return {'ok':False,'error':exc.as_dict()}
    except Exception:
        return {'ok':False,'error':{'code':'worker_failure','phase':'worker'}}

if __name__=='__main__':
    result=json.dumps(main(),allow_nan=False,separators=(',',':')).encode()
    if len(result)>1_048_576:
        result=b'{"ok":false,"error":{"code":"worker_output_limit","phase":"transport"}}'
    sys.stdout.buffer.write(result)
