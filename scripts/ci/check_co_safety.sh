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
TMPDIR="$scratch" python3 -IB - "$root" "$build_dir" "$cdb" "$coroutine_dir" "$infra_dir" "$scratch" "$json_out" "$verify_negatives" <<'PY' || status=$?
import collections
import json
import shlex
import subprocess
import sys
from pathlib import Path

root, build_dir, cdb, coroutine, infra, scratch = map(Path, sys.argv[1:7])
json_out, verify_negatives = sys.argv[7:]
checker = scratch / 'toolkit/tools/lint/bbt_check.py'
plugin = scratch / 'coroutine/scripts/checks/plugin.json'
rules = {f'{family}{i:02}' for family, count in (('A', 7), ('C', 4), ('D', 6)) for i in range(1, count + 1)}
uncertainty_rules = {'A07', 'D06'}


def read_cmake_bool(cache_path, key):
    if not cache_path.is_file():
        raise ValueError(f'missing {cache_path} for independent TU inventory')
    prefix = f'{key}:BOOL='
    true_vals = {'ON', 'TRUE', '1', 'YES', 'Y'}
    false_vals = {'OFF', 'FALSE', '0', 'NO', 'N', 'IGNORE', 'NOTFOUND', ''}
    for line in cache_path.read_text(encoding='utf-8').splitlines():
        if line.startswith(prefix):
            val = line[len(prefix):].strip().upper()
            if val in true_vals:
                return True
            if val in false_vals or val.endswith('-NOTFOUND'):
                return False
            raise ValueError(f'unrecognized CMake BOOL value for {key} in {cache_path}: {val!r}')
    raise ValueError(f'missing {key}:BOOL entry in {cache_path} for independent TU inventory')


def expected_framework_tus():
    repo_tus = {
        path.relative_to(root).as_posix()
        for path in (root / 'bbt/framework').rglob('*.cc')
    }
    if not repo_tus:
        raise ValueError('no framework .cc sources found under bbt/framework')
    diag_enabled = read_cmake_bool(build_dir / 'CMakeCache.txt', 'BBT_FRAMEWORK_ENABLE_DIAGNOSTICS')
    res_file = build_dir / 'framework-resource-headers.txt'
    if not res_file.is_file():
        raise ValueError(f'missing {res_file} for independent resource TU inventory')
    built_resources = {line.strip() for line in res_file.read_text(encoding='utf-8').splitlines() if line.strip()}
    ext_file = build_dir / 'framework-ext-targets.txt'
    if not ext_file.is_file():
        raise ValueError(f'missing {ext_file} for independent extension TU inventory')
    built_exts = {line.strip() for line in ext_file.read_text(encoding='utf-8').splitlines() if line.strip()}
    expected = set()
    for tu in repo_tus:
        if tu == 'bbt/framework/diagnostic/Diagnostics.cc':
            if diag_enabled:
                expected.add(tu)
        elif tu == 'bbt/framework/RedisNetResource.cc':
            if 'RedisNetResource.hpp' in built_resources:
                expected.add(tu)
        elif tu == 'bbt/framework/MongoDbResource.cc':
            if 'MongoDbResource.hpp' in built_resources:
                expected.add(tu)
        elif tu == 'bbt/framework/ext/HttpIngress.cc':
            if 'HttpIngress' in built_exts:
                expected.add(tu)
        else:
            expected.add(tu)
    return expected, repo_tus


def read_groups(scan_root, db_path, subdir=None):
    groups = collections.defaultdict(dict)
    entries = json.loads(db_path.read_text(encoding='utf-8'))
    if not isinstance(entries, list):
        raise ValueError('CDB must be an array')
    prefix = (scan_root / subdir).resolve() if subdir else scan_root.resolve()
    for entry in entries:
        directory = Path(entry['directory'])
        source = (directory / entry['file']).resolve()
        if source.suffix != '.cc' or not source.is_relative_to(prefix):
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
        tu = source.relative_to(scan_root).as_posix()
        group.setdefault(tu, {**entry, 'arguments': args})
    if not groups:
        raise ValueError('no matching .cc translation units in CDB')
    return list(groups.values())


def check_tu_completeness(expected_tus, cdb_tus):
    missing = sorted(expected_tus - cdb_tus)
    return missing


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

    partial_dir = scratch / 'negative-partial'
    partial_dir.mkdir()
    present = partial_dir / 'present.cc'
    omitted = partial_dir / 'omitted.cc'
    present.write_text('int ok_present() { return 1; }\n', encoding='utf-8')
    omitted.write_text('int ok_omitted() { return 2; }\n', encoding='utf-8')
    partial_db = partial_dir / 'compile_commands.json'
    partial_db.write_text(json.dumps([dict(directory=str(partial_dir), file=str(present),
                                           arguments=['c++', '-std=c++17', '-c', str(present)])]),
                          encoding='utf-8')
    partial_expected = {p.relative_to(partial_dir).as_posix() for p in partial_dir.rglob('*.cc')}
    partial_status, partial_report = audit_build(
        partial_dir, partial_db, partial_expected, partial_expected,
        subdir=None, work_prefix='neg-partial', emit_issues=False)
    if (partial_status != 2 or partial_report['missing_tus'] != ['omitted.cc']
            or partial_report['parsed_tus'] != 1 or partial_report['total_tus'] != 2):
        raise ValueError(
            f'partial CDB negative did not return exit 2 with missing=omitted.cc '
            f'(got exit={partial_status}, missing={partial_report["missing_tus"]}, '
            f'parsed={partial_report["parsed_tus"]}/{partial_report["total_tus"]})')
    print(f'co-safety: negative partial-cdb exit={partial_status} missing={",".join(partial_report["missing_tus"])}')
    return dict(rule=rule, coverage=gap, partial_cdb=partial_report)


def print_issue(row, detail):
    print(f"{row['file']}:{row['line']}: [{row['id']}] {detail}", file=sys.stderr)


def audit_build(scan_root, db_path, expected_tus, repo_tus, subdir=None,
                work_prefix='group', emit_issues=True):
    groups = read_groups(scan_root, db_path, subdir)
    cdb_tus = {tu for group in groups for tu in group}
    missing_tus = check_tu_completeness(expected_tus, cdb_tus)
    unexpected_tus = sorted(cdb_tus - repo_tus)
    total = len(expected_tus)
    scans, findings, gaps, errors, upstream_exits = [], [], [], [], []
    if missing_tus:
        errors.append(f'CDB missing expected framework TUs: {", ".join(missing_tus)}')
    if unexpected_tus:
        errors.append(f'CDB contains unexpected non-repo TUs: {", ".join(unexpected_tus)}')

    parsed_set = set()
    for index, group in enumerate(groups, 1):
        db = scratch / f'{work_prefix}-{index}.json'
        tus = sorted(group)
        db.write_text(json.dumps(list(group.values())), encoding='utf-8')
        try:
            report = run_check(scan_root, db, tus)
            scans.append(dict(tus=tus, report=report))
            upstream_exits.append(report['exit'])
            metrics = report.get('metrics')
            if (not isinstance(metrics, dict) or metrics.get('tu_ast') != len(tus)
                    or sorted(report['targets']) != tus or sorted(report['parsed']) != tus
                    or not rules.issubset(report['checks'])):
                errors.append(f'group {index}: incomplete TU or rule coverage')
            parsed_set.update(set(report['parsed']).intersection(expected_tus))
            findings.extend(report['findings'])
            gaps.extend(report['gaps'])
        except (OSError, ValueError, TypeError) as error:
            errors.append(f'group {index}: {error}')
    parsed = len(parsed_set)

    counts = collections.Counter()
    input_or_header_gaps = []
    for row in findings:
        if emit_issues:
            print_issue(row, row['message'])
    for gap in gaps:
        if (gap['id'] == gap['code'] and gap['id'] in uncertainty_rules
                and not any(text in gap['reason'] for text in ('include path', 'project-local header', 'untrusted header'))):
            counts[gap['id']] += 1
        else:
            input_or_header_gaps.append(gap)
            if emit_issues:
                print_issue(gap, f"{gap['code']}: {gap['reason']}")

    # Preserve strict upstream exit semantics: ANY analysis gap (including A07/D06),
    # missing TU, or upstream exit=2 yields exit=2; never downgrade gaps to 0.
    has_incomplete_coverage = bool(
        errors or gaps or missing_tus or unexpected_tus or parsed != total
        or any(code == 2 for code in upstream_exits)
    )
    has_findings = bool(findings or any(code == 1 for code in upstream_exits))
    status = 2 if has_incomplete_coverage else (1 if has_findings else 0)
    summary = dict(
        schema_version=1, exit=status, total_tus=total, parsed_tus=parsed,
        expected_tus=sorted(expected_tus), missing_tus=missing_tus,
        unexpected_tus=unexpected_tus, upstream_exits=upstream_exits,
        findings=findings, gaps=gaps, input_or_header_gaps=input_or_header_gaps,
        tool_uncertainty={rule: counts[rule] for rule in sorted(uncertainty_rules)},
        errors=errors, groups=scans,
    )
    return status, summary


def main():
    expected_tus, repo_tus = expected_framework_tus()
    status, summary = audit_build(root, cdb, expected_tus, repo_tus, subdir='bbt/framework')
    negatives = {}
    if verify_negatives == '1':
        try:
            negatives = verify()
        except (OSError, ValueError, TypeError) as error:
            summary['errors'].append(str(error))
            status = 2
            summary['exit'] = 2
    for error in summary['errors']:
        print(f'co-safety: {error}', file=sys.stderr)

    print(f'co-safety: exit={status} tus={summary["parsed_tus"]}/{summary["total_tus"]} '
          f'findings={len(summary["findings"])} total_gaps={len(summary["gaps"])} '
          f'input_or_header_gaps={len(summary["input_or_header_gaps"])} '
          f'A07={summary["tool_uncertainty"]["A07"]} D06={summary["tool_uncertainty"]["D06"]} '
          f'groups={len(summary["groups"])}')
    if json_out:
        summary['negatives'] = negatives
        Path(json_out).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return status


try:
    sys.exit(main())
except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
    print(f'co-safety: {error}', file=sys.stderr)
    sys.exit(2)
PY
case "$status" in 0|1|2) exit "$status" ;; *) fail "analysis driver exited $status" ;; esac
