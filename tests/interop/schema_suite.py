r"""JSON-Schema-Test-Suite 的 Draft 2020-12 对照驱动（tests/interop）。

把套件用例成批喂给 Schema_probe（本仓 adapter），同时用 Python
`jsonschema.Draft202012Validator` 作独立对照，逐条比对「套件期望值 / Python
判定 / adapter 判定」三方结果。

用法：
  python schema_suite.py <JSON-Schema-Test-Suite 根目录> <Schema_probe 可执行>

分桶口径：
  pass      adapter 判定与套件期望一致
  mismatch  adapter 判定与套件期望不一致（实现偏差）
  blocked   无判定：该行 parse/compile 失败，或运行期校验自身失败（'E'，不冒充
            通过）
  oracle_*  仅记录 Python 对照是否与套件期望一致；对照无法表达（如 \p{...}
            抛 PatternError）不算 adapter 偏差

只有 required 分桶的 mismatch/blocked 让退出码非零；两份 optional 文件的
pass/mismatch/blocked 只记录、不影响退出码，其余 optional 文件不在本次范围。
required 分桶为空（套件目录不完整）同样按失败处理。输出 JSON 到 stdout。
"""

import collections
import json
import os
from pathlib import Path
import subprocess
import sys

from jsonschema import Draft202012Validator
from referencing import Registry
from referencing.jsonschema import DRAFT202012

root = Path(sys.argv[1])
cases = root / 'tests' / 'draft2020-12'
optional = ['optional/ecmascript-regex.json', 'optional/non-bmp-regex.json']
files = sorted(cases.glob('*.json')) + [cases / name for name in optional]
remotes = {f'http://localhost:1234/{p.relative_to(root / "remotes").as_posix()}': json.loads(p.read_text())
           for p in (root / 'remotes').rglob('*.json')}
registry = Registry().with_resources((uri, DRAFT202012.create_resource(value)) for uri, value in remotes.items())
groups = [(path.relative_to(cases).as_posix(), group) for path in files for group in json.loads(path.read_text())]
lines = [json.dumps(remotes, ensure_ascii=False)]
for _, group in groups:
    lines.append(json.dumps({'schema': group['schema'], 'tests': [test['data'] for test in group['tests']]}, ensure_ascii=False))
process = subprocess.run([sys.argv[2]], input='\n'.join(lines) + '\n', text=True, capture_output=True, timeout=75, env=os.environ)
if process.returncode:
    print(process.stderr, file=sys.stderr)
    raise SystemExit(f'validator process failed: {process.returncode}')
rows = process.stdout.splitlines()
assert len(rows) == len(groups), (len(rows), len(groups), process.stderr)
report = []
counts = collections.defaultdict(collections.Counter)
for (path, group), output in zip(groups, rows, strict=True):
    bucket = path if path in optional else 'required'
    error = output if output.startswith(('parse:', 'compile:')) else ''
    tests = group['tests']
    if not error:
        assert len(output) == len(tests) and set(output) <= set('01E'), (output, path, group['description'])
    validator = Draft202012Validator(group['schema'], registry=registry)
    for index, test in enumerate(tests):
        expected = test['valid']
        try:
            oracle = validator.is_valid(test['data'])
        except Exception as exc:
            oracle = type(exc).__name__
        actual = error or output[index]
        result = ('blocked' if error or actual == 'E' else 'pass' if (actual == '1') == expected else 'mismatch')
        counts[bucket][result] += 1
        counts[bucket]['oracle_agrees' if oracle == expected else 'oracle_differs'] += 1
        if result != 'pass' or oracle != expected:
            report.append(dict(file=path, group=group['description'], case=test['description'], expected=expected,
                               oracle=oracle, adapter=actual, schema=group['schema'], instance=test['data']))
print(json.dumps({'files': len(files), 'groups': len(groups), 'totals': counts, 'differences': report}, ensure_ascii=True, indent=2))
if not any(counts['required'].values()):
    print('required bucket is empty: suite checkout incomplete?', file=sys.stderr)
    raise SystemExit(2)
raise SystemExit(1 if counts['required']['blocked'] or counts['required']['mismatch'] else 0)
