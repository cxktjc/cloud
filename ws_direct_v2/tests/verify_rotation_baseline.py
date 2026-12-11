"""Reproduce remaining regression failures using all pre-change production modules."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

import pytest

ROOT = Path(__file__).resolve().parents[1]


def failures(path):
    nodes = []
    for case in ET.parse(path).iter('testcase'):
        if case.find('failure') is not None or case.find('error') is not None:
            module, cls = case.attrib['classname'].rsplit('.', 1)
            nodes.append(module.replace('.', '/')+'.py::'+cls+'::'+case.attrib['name'])
    return sorted(nodes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--current', type=Path, required=True)
    parser.add_argument('--revision', default='a32d446')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    nodes = failures(args.current)
    if not nodes:
        raise RuntimeError('no failed current regression nodes to compare')
    parent = ROOT/'var/validation_v2'
    parent.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(ROOT))
    import v9711_live.execution as package
    import v9711_live.exchange as exchange
    modules = ('dual_book', 'dual_trade', 'dual_rotation', 'dual_diagnostics',
               'entry_opportunities', 'ws_market', 'cancel_pacing', 'dual_gate',
               'dual_unsent_retry', 'batch_entry', 'client', 'terminal', 'nonblocking_io', 'submit_errors',
               'ws_direct', 'entry_quotes', 'entry_timing')
    hashes = {}
    baseline_xml = args.output.with_suffix('.xml')
    with tempfile.TemporaryDirectory(prefix='rotation_baseline_', dir=parent) as temp:
        folder = Path(temp)
        overlays = ((package, 'execution', modules), (exchange, 'exchange', ('binance_futures_trade_ws',)))
        for target, directory, names in overlays:
            destination = folder/directory
            destination.mkdir()
            for name in names:
                source = subprocess.run(['git', '-c', 'safe.directory='+ROOT.parent.as_posix(), 'show',
                    f'{args.revision}:ws_direct_v2/v9711_live/{directory}/{name}.py'],
                    cwd=ROOT, check=True, capture_output=True).stdout
                (destination/(name+'.py')).write_bytes(source)
                hashes[directory+'/'+name] = hashlib.sha256(source).hexdigest()
            target.__path__.insert(0, str(destination))
        try:
            status = pytest.main(['-q', '-p', 'no:cacheprovider', '--tb=no',
                '--junitxml='+str(baseline_xml), *nodes])
        finally:
            for target, directory, _ in overlays:
                target.__path__.remove(str(folder/directory))
    same = failures(baseline_xml) == nodes
    result = dict(revision=args.revision, nodes=nodes, failed_nodes=len(nodes),
                  all_failures_reproduced=same and status == 1, source_hashes=hashes)
    args.output.write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(result, indent=2))
    return 0 if result['all_failures_reproduced'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
