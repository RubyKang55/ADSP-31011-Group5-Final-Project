"""Offline checks for the Cloud Workflows file (Ellena). Runs in GitHub Actions on every push; no cloud access.

Run from the repository root:  python orchestration/check_workflow.py
Exit code 0 = all checks passed, 1 = something is wrong (the reason is printed).

What it checks
  1. The file is valid YAML and has a `main` workflow with params and steps.
  2. Every `call:` goes to a subworkflow defined in this file, or to a built-in (http., sys., text., ...).
  3. Every `next:` points to a step that exists in the same list (or end / continue / break).
  4. No step name is used twice in the same list.
  5. Every ${...} expression has balanced brackets and quotes.
  6. Every script in the daily chain exists in code/ (catches a renamed or deleted script before 4 AM does).
"""
import os
import re
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, 'orchestration', 'daily_refresh.workflow.yaml')
BUILTINS = ('http.', 'sys.', 'text.', 'json.', 'list.', 'map.', 'math.', 'time.', 'base64.', 'events.',
            'retry.', 'uuid.', 'hash.', 'googleapis.', 'experimental.')
JUMPS = {'end', 'continue', 'break'}

errors = []


def walk_steps(steps, where, subworkflows):
    """Check one list of steps (and the nested lists inside it)."""
    if not isinstance(steps, list):
        errors.append(f'{where}: "steps" must be a list')
        return
    names = []
    for item in steps:
        if not isinstance(item, dict) or len(item) != 1:
            errors.append(f'{where}: each step must be a single "name: body" pair, got {item!r:.80}')
            continue
        names.append(next(iter(item)))
    for n in {n for n in names if names.count(n) > 1}:
        errors.append(f'{where}: step name "{n}" is used twice')
    for item in steps:
        if not isinstance(item, dict) or len(item) != 1:
            continue
        name, body = next(iter(item.items()))
        check_body(body, f'{where} > {name}', names, subworkflows)


def check_body(body, where, names, subworkflows):
    if not isinstance(body, dict):
        return
    call = body.get('call')
    if isinstance(call, str) and not call.startswith(BUILTINS) and call not in subworkflows:
        errors.append(f'{where}: calls "{call}", which is not a subworkflow in this file')
    nxt = body.get('next')
    if isinstance(nxt, str) and nxt not in names and nxt not in JUMPS:
        errors.append(f'{where}: next: "{nxt}" is not a step in this list')
    for cond in body.get('switch') or []:
        if isinstance(cond, dict):
            check_body(cond, f'{where} (switch)', names, subworkflows)
            if 'steps' in cond:
                walk_steps(cond['steps'], f'{where} (switch)', subworkflows)
    if 'steps' in body:
        walk_steps(body['steps'], where, subworkflows)
    for key in ('for', 'try', 'except'):
        part = body.get(key)
        if isinstance(part, dict):
            if 'steps' in part:
                walk_steps(part['steps'], f'{where} ({key})', subworkflows)
            else:
                check_body(part, f'{where} ({key})', names, subworkflows)
    for branch in (body.get('parallel') or {}).get('branches') or []:
        for bname, bbody in branch.items():
            walk_steps((bbody or {}).get('steps'), f'{where} > {bname}', subworkflows)


def check_expressions(text):
    """Every ${...} must close, with balanced () [] {} and quotes inside."""
    i = 0
    while True:
        i = text.find('${', i)
        if i < 0:
            return
        line = text.count('\n', 0, i) + 1
        depth, quote, j = 0, None, i + 1
        while j < len(text):
            c = text[j]
            if quote:
                if c == '\\':
                    j += 1
                elif c == quote:
                    quote = None
            elif c in '"\'':
                quote = c
            elif c in '([{':
                depth += 1
            elif c in ')]}':
                depth -= 1
                if depth == 0:
                    break
            elif c == '\n':
                break
            j += 1
        if depth != 0 or quote:
            errors.append(f'line {line}: expression starting with "{text[i:i + 40]}" is not closed properly')
        i = j + 1


def main():
    with open(WORKFLOW, encoding='utf-8') as f:
        text = f.read()
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError as e:
        print(f'FAIL: not valid YAML: {e}')
        return 1
    if not isinstance(doc, dict) or 'main' not in doc:
        print('FAIL: the file must have a "main" workflow at the top level')
        return 1

    subworkflows = {k for k in doc if k != 'main'}
    for wf, body in doc.items():
        if not isinstance(body, dict) or 'steps' not in body:
            errors.append(f'{wf}: needs "steps"')
            continue
        if wf == 'main' and len(body.get('params') or []) > 1:
            errors.append('main: can take at most one parameter')
        walk_steps(body['steps'], wf, subworkflows)

    check_expressions(text)

    scripts = re.findall(r'"script":\s*"([\w.]+\.py)"', text)
    if not scripts:
        errors.append('could not find the daily chain (no "script": "...py" entries)')
    for s in scripts:
        if not os.path.exists(os.path.join(ROOT, 'code', s)):
            errors.append(f'daily chain runs code/{s}, but that file is not in the repo')

    print(f'Checked {os.path.relpath(WORKFLOW, ROOT)}: {len(doc)} workflows '
          f'({", ".join(doc)}), {len(scripts)} chain scripts ({", ".join(scripts)})')
    if errors:
        for e in errors:
            print('FAIL:', e)
        return 1
    print('RESULT: all workflow checks passed')
    return 0


if __name__ == '__main__':
    sys.exit(main())
