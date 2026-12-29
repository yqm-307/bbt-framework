#!/usr/bin/env bash
set -euo pipefail

fail() { printf 'co-safety: %s\n' "$*" >&2; exit 2; }

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P) || fail 'cannot locate repository'
build_dir=build
coroutine_dir=.deps/coroutine-main
infra_dir=.deps/infra-main
json_out=
verify_negatives=0
while (($#)); do
    case "$1" in
        --build-dir|--coroutine-dir|--infra-dir|--json-out)
            [[ $# -ge 2 && -n "$2" && "$2" != --* ]] || fail "missing value for $1"
            case "$1" in
                --build-dir) build_dir=$2 ;;
                --coroutine-dir) coroutine_dir=$2 ;;
                --infra-dir) infra_dir=$2 ;;
                --json-out) json_out=$2 ;;
            esac
            shift 2 ;;
        --verify-negatives) verify_negatives=1; shift ;;
        --help)
            printf '%s\n' 'Usage: check_co_safety.sh [--build-dir DIR] [--coroutine-dir DIR] [--infra-dir DIR] [--json-out FILE] [--verify-negatives]'
            exit 0 ;;
        *) fail "unknown option: $1" ;;
    esac
done

for tool in python3 clangd; do
    command -v "$tool" >/dev/null || fail "$tool is required"
done
cdb=$build_dir/compile_commands.json
[[ -f "$cdb" ]] || fail "missing $cdb (configure with CMAKE_EXPORT_COMPILE_COMMANDS=ON)"
coroutine_dir=$(cd -- "$coroutine_dir" && pwd -P) || fail 'cannot locate coroutine source'
infra_dir=$(cd -- "$infra_dir" && pwd -P) || fail 'cannot locate infra source'
scratch_parent=$(cd -- "${TMPDIR:-/tmp}" && pwd -P) || fail 'cannot locate temporary directory'
case "$scratch_parent/" in "$root/"*) fail 'TMPDIR must be outside the scan root' ;; esac
scratch=$(mktemp -d "$scratch_parent/bbt-co-safety.XXXXXXXX") || fail 'cannot create temporary directory'
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 2' HUP INT TERM
mkdir -- "$scratch/toolkit" "$scratch/coroutine" || fail 'cannot create archive destinations'
git -C "$root/third-party/bbtools-pub/third-party/bbt-agent-toolkit" archive HEAD tools/lint \
    | tar -x -C "$scratch/toolkit" || fail 'cannot archive toolkit HEAD'
git -C "$coroutine_dir" archive HEAD scripts/checks/plugin.py scripts/checks/plugin.json \
    | tar -x -C "$scratch/coroutine" || fail 'cannot archive coroutine plugin HEAD'

status=0
TMPDIR="$scratch" python3 -IB - "$root" "$cdb" "$coroutine_dir" "$infra_dir" "$scratch" "$json_out" "$verify_negatives" <<'PY' || status=$?
import collections
import json
import shlex
import subprocess
import sys
from pathlib import Path

root, cdb, coroutine, infra, scratch = map(Path, sys.argv[1:6])
json_out, verify_negatives = sys.argv[6:]
checker = scratch / 'toolkit/tools/lint/bbt_check.py'
plugin = scratch / 'coroutine/scripts/checks/plugin.json'
rules = {f'{family}{i:02}' for family, count in (('A', 7), ('C', 4), ('D', 6)) for i in range(1, count + 1)}
limited = {'A07', 'D06'}


def read_groups():
    groups = collections.defaultdict(dict)
    entries = json.loads(cdb.read_text(encoding='utf-8'))
    if not isinstance(entries, list):
        raise ValueError('CDB must be an array')
    for entry in entries:
        directory = Path(entry['directory'])
        source = (directory / entry['file']).resolve()
        if source.suffix != '.cc' or not source.is_relative_to(root / 'bbt/framework'):
            continue
        if not directory.is_absolute():
            raise ValueError(f'{source}: CDB working directory must be absolute')
        args = entry.get('arguments')
        if args is None:
            args = shlex.split(entry['command'])
        if not isinstance(args, list) or not args or not all(isinstance(arg, str) for arg in args):
            raise ValueError(f'{source}: invalid CDB command')
        flags = [args[0]]
        skip = False
        for arg in args[1:]:
            if skip:
                skip = False
            elif arg == '-o':
                skip = True
            elif arg == '-c' or arg.startswith('-o'):
                continue
            elif arg.startswith('-') or (directory / arg).resolve() != source:
                flags.append(arg)
        group = groups[(str(directory.resolve()), *flags)]
        tu = source.relative_to(root).as_posix()
        group.setdefault(tu, {**entry, 'arguments': args})
    if not groups:
        raise ValueError('no framework .cc translation units in CDB')
    return groups.values()


def run_check(scan_root, db, tus):
    command = [sys.executable, '-IB', str(checker), '--root', str(scan_root), '--cdb', str(db),
               '--plugin', str(plugin), '--header-root', f'bbtco={coroutine}', '--dep-root', str(infra),
               '--format', 'json']
    for tu in tus:
        command.extend(('--tu', tu))
    process = subprocess.run(command, text=True, stdout=subprocess.PIPE, check=False)
    report = json.loads(process.stdout)
    if (not isinstance(report, dict) or report.get('schema_version') != 1
            or type(report.get('exit')) is not int or report['exit'] != process.returncode
            or process.returncode not in (0, 1, 2)
            or any(not isinstance(report.get(key), list) for key in ('targets', 'parsed', 'checks', 'findings', 'gaps'))):
        raise ValueError('invalid checker JSON report or mismatched exit status')
    for field, keys in (('findings', ('file', 'line', 'id', 'message')), ('gaps', ('file', 'line', 'id', 'code', 'reason'))):
        if any(not isinstance(row, dict) or not all(key in row for key in keys) for row in report[field]):
            raise ValueError(f'invalid checker JSON {field}')
    return report


def verify():
    fixture = scratch / 'negative'
    fixture.mkdir()
    source = fixture / 'main.cc'
    source.write_text('#include <bbt/coroutine/object/CoRuntimeOnly.hpp>\n'
                      '#include <bbt/coroutine/syntax/Async.hpp>\n'
                      'struct CoObj : bbt::co::CoRuntimeOnly {};\n'
                      'struct Leaked { CoObj* ptr = nullptr; };\n'
                      'bbt_co_async int pending() { return 7; }\n'
                      'bbt_co_async int caller() { return pending(); }\n', encoding='utf-8')
    db = fixture / 'compile_commands.json'
    db.write_text(json.dumps([dict(directory=str(fixture), file=str(source),
                                   arguments=['c++', '-std=c++17', '-I', str(coroutine), '-c', str(source)])]),
                  encoding='utf-8')
    rule = run_check(fixture, db, [source.name])
    found_ids = {row['id'] for row in rule['findings']}
    if (rule['exit'] != 1 or rule['parsed'] != [source.name] or rule['gaps']
            or not ({'A02', 'D04'}.issubset(found_ids))):
        raise ValueError(f'rule negative did not return exit 1 with A02+D04 and complete coverage (got exit={rule["exit"]}, ids={sorted(found_ids)})')
    print('co-safety: negative rule exit=1 findings=A02,D04')
    gap = run_check(fixture, fixture / 'missing.json', [source.name])
    if (gap['exit'] != 2 or not any(row['id'] == 'INPUT' and row['code'] == 'NO_BUILD_DB' for row in gap['gaps'])):
        raise ValueError('coverage negative did not return exit 2 with INPUT/NO_BUILD_DB')
    print('co-safety: negative coverage exit=2 gap=INPUT/NO_BUILD_DB')
    return dict(rule=rule, coverage=gap)


def print_issue(row, detail):
    print(f"{row['file']}:{row['line']}: [{row['id']}] {detail}", file=sys.stderr)


def main():
    groups = read_groups()
    total = sum(map(len, groups))
    scans, findings, gaps, errors = [], [], [], []
    parsed = 0
    for index, group in enumerate(groups, 1):
        db = scratch / f'group-{index}.json'
        tus = sorted(group)
        db.write_text(json.dumps(list(group.values())), encoding='utf-8')
        try:
            report = run_check(root, db, tus)
            scans.append(dict(tus=tus, report=report))
            metrics = report.get('metrics')
            if (not isinstance(metrics, dict) or metrics.get('tu_ast') != len(tus)
                    or sorted(report['targets']) != tus or sorted(report['parsed']) != tus
                    or not rules.issubset(report['checks'])):
                errors.append(f'group {index}: incomplete TU or rule coverage')
            parsed += len(set(report['parsed']).intersection(tus))
            findings.extend(report['findings'])
            gaps.extend(report['gaps'])
        except (OSError, ValueError, TypeError) as error:
            errors.append(f'group {index}: {error}')

    for row in findings:
        print_issue(row, row['message'])
    counts = collections.Counter()
    blocking = []
    for gap in gaps:
        # Keep the plugin's uncertainty records visible, but fail on input and include discovery errors.
        if (gap['id'] == gap['code'] and gap['id'] in limited
                and not any(text in gap['reason'] for text in ('include path', 'project-local header', 'untrusted header'))):
            counts[gap['id']] += 1
        else:
            blocking.append(gap)
            print_issue(gap, f"{gap['code']}: {gap['reason']}")

    negatives = {}
    if verify_negatives == '1':
        try:
            negatives = verify()
        except (OSError, ValueError, TypeError) as error:
            errors.append(str(error))
    for error in errors:
        print(f'co-safety: {error}', file=sys.stderr)
    status = 2 if errors or blocking or parsed != total else int(bool(findings))
    print(f'co-safety: tus={parsed}/{total} findings={len(findings)} gaps={len(blocking)} '
          f'A07={counts["A07"]} D06={counts["D06"]} groups={len(groups)}')
    if json_out:
        summary = dict(schema_version=1, exit=status, total_tus=total, parsed_tus=parsed,
                       findings=findings, gaps=gaps, blocking_gaps=blocking,
                       tool_uncertainty={rule: counts[rule] for rule in sorted(limited)},
                       errors=errors, groups=scans, negatives=negatives)
        Path(json_out).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return status


try:
    sys.exit(main())
except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
    print(f'co-safety: {error}', file=sys.stderr)
    sys.exit(2)
PY
case "$status" in 0|1|2) exit "$status" ;; *) fail "analysis driver exited $status" ;; esac
