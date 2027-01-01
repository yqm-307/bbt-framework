#!/usr/bin/env python3
"""bbt-framework 组件式服务示例的验收驱动器（Python 标准库，无第三方依赖）。

由 ctest 调用：
  component_services_run.py --bin <component_services> [--results <json>]

职责（全部是真实进程 + 公开 `bbt::framework` API 的运行证据）：
  1. 运行 shared 场景两次（同一二进制，分别传入 `--cart-target cart-private`
     与 `--cart-target warehouse-alternate`）：验证类型目录装配、角色名与实例名
     分离、运行中创建不自动激活、共享 vs 私有作用域与级联启停、仅改装配输入即
     切换启动前静态绑定目标、启动失败隔离与诊断、observer 寿命及干净收口；
  2. 验证命令行参数边界（无效 `--cart-target` 与 `--price` 在入口拒绝，返回 90）；
  3. 并发启动两个独立 node 进程：同一业务头各自装配自己的组件实例，断言 PID
     不同、各自购物车总额只由本进程配置决定（不共享对象）；
  4. 解析 fixture journal 的 `event=check name=... ok=1|0` 与业务事件，断言必需
     检查项全部出现且通过，最后写 results JSON。

异常路径 finally 回收自有子进程，不触碰他人进程；每个子进程有硬超时。
"""

import argparse
import json
import os
import subprocess
import sys
import time

CASE_TIMEOUT_S = 90

REQUIRED_SHARED_CHECKS = [
    "hot_install_not_started",
    "services_own_distinct_price_books",
    "direct_component_lifecycle_rejected",
    "both_services_running",
    "component_instances_isolated",
    "price_reload_observed",
    "stop_cascades_only_to_private",
    "uninstall_releases_private",
    "start_failure_isolated_and_recorded",
    "observer_saw_running_and_destroyed",
    "clean_stop",
]

REQUIRED_NODE_CHECKS = [
    "node_clean_stop",
]

_FAILURES = []


def check(cond, label, detail=""):
    if not cond:
        _FAILURES.append(f"{label}: {detail}" if detail else label)
        print(f"FAIL {label} {detail}", file=sys.stderr)
    else:
        print(f"PASS {label} {detail}")
    return cond


def read_journal(path):
    """把 `event=... k=v` 行解析成 dict 列表；值不含空格（fixture 侧约定）。"""
    entries = []
    if not os.path.exists(path):
        return entries
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rec = {}
            for token in line.split(" "):
                if "=" in token:
                    k, v = token.split("=", 1)
                    rec[k] = v
            entries.append(rec)
    return entries


def run_child(argv, timeout_s=CASE_TIMEOUT_S):
    """运行自有子进程，返回 (rc, stdout, stderr)；超时即杀并记失败。"""
    proc = subprocess.Popen(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        out, err = proc.communicate(timeout=timeout_s)
        return proc.returncode, out, err
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
        return None, out, err
    finally:
        if proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                _FAILURES.append(f"child_not_reaped: pid={proc.pid}")
                print(f"FAIL child_not_reaped pid={proc.pid}", file=sys.stderr)


def spool(stdout, stderr):
    for line in (stdout or "").splitlines():
        print(f"  fixture| {line}")
    for line in (stderr or "").splitlines():
        print(f"  fixture! {line}")


def checks_by_name(entries):
    return {
        e["name"]: e
        for e in entries
        if e.get("event") == "check" and "name" in e
    }


def verify_checks(entries, required, scenario):
    seen = checks_by_name(entries)
    missing = [n for n in required if n not in seen]
    failed = [n for n in required if n in seen and seen[n].get("ok") != "1"]
    check(not missing, f"{scenario}.required_checks_present",
          f"missing={','.join(missing) if missing else 'none'}")
    check(not failed, f"{scenario}.required_checks_passed",
          f"failed={','.join(failed) if failed else 'none'}")
    unexpected = [
        e["name"] for e in entries
        if e.get("event") == "check" and e.get("ok") == "0"
    ]
    check(not unexpected, f"{scenario}.no_failed_checks",
          f"failed={','.join(unexpected) if unexpected else 'none'}")
    return seen


def run_shared_variant(binary, tmpdir, cart_target, expected_seqs, expected_totals):
    tag = f"shared[{cart_target}]"
    print(f"\n=== {tag}: 共享/私有装配 + 冻结拓扑 + 重载 + 失败隔离 + 收口 ===")
    journal = os.path.join(tmpdir, f"shared-{cart_target}.journal")
    rc, out, err = run_child([
        binary, "shared", "--journal", journal, "--cart-target", cart_target
    ])
    spool(out, err)
    entries = read_journal(journal)
    before = len(_FAILURES)
    check(rc == 0, f"{tag}.exit_code", f"rc={rc}")
    seen = verify_checks(entries, REQUIRED_SHARED_CHECKS, tag)

    hooks = [
        e for e in entries
        if e.get("event") == "component_hook" and "phase" in e
    ]
    phases = [e["phase"] for e in hooks]
    check("install" in phases and "start" in phases,
          f"{tag}.component_hook_install_and_start", f"phases={phases}")
    if "stop" in phases and "uninstall" in phases:
        check(phases.index("stop") < phases.index("uninstall"),
              f"{tag}.hook_order_stop_before_uninstall", f"phases={phases}")
    else:
        check(False, f"{tag}.hook_order_stop_before_uninstall", f"phases={phases}")

    reloads = [e for e in entries if e.get("event") == "price_reload"]
    check(len(reloads) == 1 and reloads[0].get("unit_price") == "1200" and reloads[0].get("reload_version") == "2",
          f"{tag}.price_reload_emitted", f"reloads={reloads}")

    cart_events = [e for e in entries if e.get("event") == "cart_start"]
    seqs = [e.get("instance_seq") for e in cart_events]
    totals = [e.get("cart_total") for e in cart_events]
    check(seqs == expected_seqs, f"{tag}.cart_target_instance_seqs",
          f"expected={expected_seqs} got={seqs}")
    check(totals == expected_totals, f"{tag}.cart_target_totals",
          f"expected={expected_totals} got={totals}")

    destroys = [e.get("version") for e in entries if e.get("event") == "component_destroy"]
    expected_versions = {"1", "2", "4"} if cart_target == "cart-private" else {"1", "3", "4"}
    check(set(destroys) == expected_versions and len(destroys) == 3,
          f"{tag}.all_three_components_destroyed", f"expected={sorted(expected_versions)} versions={destroys}")

    end = [e for e in entries if e.get("event") == "run_end"]
    check(bool(end) and end[-1].get("rc") == "0", f"{tag}.run_end_clean",
          f"end={end[-1] if end else 'none'}")
    return {
        "status": "pass" if rc == 0 and len(_FAILURES) == before else "fail",
        "checks": len(seen),
        "cart_totals": totals,
    }


def scenario_cli_validation(binary, tmpdir):
    print("\n=== cli arguments: validation and int-safe boundary ===")
    bad_target_journal = os.path.join(tmpdir, "bad-target.journal")
    rc, _, err = run_child([
        binary, "shared", "--journal", bad_target_journal,
        "--cart-target", "unknown-target",
    ])
    check(rc == 90, "cli.unknown_cart_target_rejected",
          f"rc={rc} stderr={err.strip()}")
    check(not os.path.exists(bad_target_journal),
          "cli.unknown_cart_target_no_journal", "journal_not_opened")

    for tag, value in [("empty", ""), ("nonnumeric", "not-a-price"),
                       ("trailing", "12junk"), ("negative", "-1"),
                       ("int_max", str(2**31 - 1)),
                       ("overflow", "9" * 100)]:
        journal = os.path.join(tmpdir, f"price-{tag}.journal")
        rc, _, err = run_child(
            [binary, "node", "--journal", journal, "--price", value])
        check(rc == 90, f"price.{tag}_rejected", f"rc={rc} stderr={err.strip()}")
        check(not os.path.exists(journal), f"price.{tag}_no_journal",
              "journal_not_opened")

    for tag, price in [("zero", 0), ("upper_bound", (2**31 - 1) // 2)]:
        journal = os.path.join(tmpdir, f"price-{tag}.journal")
        rc, _, err = run_child(
            [binary, "node", "--journal", journal, "--price", str(price)])
        entries = read_journal(journal)
        cart = name_or_none([e for e in entries
                             if e.get("event") == "cart_start"])
        check(rc == 0 and cart is not None and cart.get("cart_total") == str(2 * price),
              f"price.{tag}_accepted",
              f"rc={rc} total={cart.get('cart_total') if cart else 'missing'} stderr={err.strip()}")


def scenario_nodes(binary, tmpdir):
    print("\n=== node: 两个独立进程复用同一业务模块 ===")
    specs = [(700, "a"), (1300, "b")]
    procs = []
    before = len(_FAILURES)
    try:
        for price, tag in specs:
            journal = os.path.join(tmpdir, f"node-{tag}.journal")
            procs.append(
                (
                    tag,
                    price,
                    journal,
                    subprocess.Popen(
                        [binary, "node", "--journal", journal,
                         "--price", str(price)],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                    ),
                )
            )
        results = []
        deadline = time.monotonic() + CASE_TIMEOUT_S
        for tag, price, journal, proc in procs:
            remaining = max(1.0, deadline - time.monotonic())
            try:
                out, err = proc.communicate(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()
                out, err = proc.communicate()
                check(False, f"node.{tag}.timeout", "killed")
                results.append(None)
                continue
            spool(out, err)
            check(proc.returncode == 0, f"node.{tag}.exit_code",
                  f"rc={proc.returncode}")
            entries = read_journal(journal)
            verify_checks(entries, REQUIRED_NODE_CHECKS, f"node.{tag}")
            nodes = [e for e in entries if e.get("event") == "node"]
            carts = [e for e in entries if e.get("event") == "cart_start"]
            check(len(nodes) == 1, f"node.{tag}.node_event",
                  f"events={len(nodes)}")
            check(len(carts) == 1, f"node.{tag}.cart_start_event",
                  f"events={len(carts)}")
            results.append((name_or_none(nodes), name_or_none(carts), price))
    finally:
        for _, _, _, proc in procs:
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    _FAILURES.append(f"child_not_reaped: pid={proc.pid}")
                    print(f"FAIL child_not_reaped pid={proc.pid}", file=sys.stderr)

    valid = [r for r in results if r and r[0] and r[1]]
    pids = [r[0]["pid"] for r in valid]
    totals = [int(r[1]["cart_total"]) for r in valid]
    prices = [r[2] for r in valid]
    check(len(pids) == 2 and pids[0] != pids[1],
          "node.distinct_pids", f"pids={pids}")
    check(totals == [2 * p for p in prices], "node.independent_totals",
          f"prices={prices} totals={totals}")
    check(all(r[1].get("instance_seq") == "2" for r in valid),
          "node.independent_instance_seq", "each_process_isolates_catalog_and_cart")
    return {
        "status": "pass" if len(_FAILURES) == before else "fail",
        "pids": pids,
        "totals": totals,
    }


def name_or_none(nodes):
    return nodes[-1] if nodes else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--results")
    args = ap.parse_args()

    if not os.path.isfile(args.bin):
        print(f"driver: binary not found: {args.bin}", file=sys.stderr)
        return 9

    tmpdir = os.path.join(
        os.environ.get("TMPDIR", "/tmp"), f"component_services.{os.getpid()}"
    )
    os.makedirs(tmpdir, exist_ok=True)

    results = {}
    try:
        results["shared_private"] = run_shared_variant(
            args.bin, tmpdir, "cart-private", ["2"], ["3000"]
        )
        results["shared_alternate"] = run_shared_variant(
            args.bin, tmpdir, "warehouse-alternate", ["2"], ["3600"]
        )
        scenario_cli_validation(args.bin, tmpdir)
        results["nodes"] = scenario_nodes(args.bin, tmpdir)
    except Exception as exc:  # noqa: BLE001 - 驱动器要给出可判定的失败
        _FAILURES.append(f"driver_exception: {exc}")
        print(f"FAIL driver_exception {exc}", file=sys.stderr)

    ok = not _FAILURES
    payload = {
        "status": "pass" if ok else "fail",
        "failures": _FAILURES,
        "scenarios": results,
    }
    if args.results:
        with open(args.results, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"\ncomponent services acceptance: {'PASS' if ok else 'FAIL'}")
    if not ok:
        for f in _FAILURES:
            print(f"  - {f}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
