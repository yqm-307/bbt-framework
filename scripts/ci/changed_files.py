#!/usr/bin/env python3
# 通用 recipe：从真实 git diff 归一受限变更集并在本仓内完成路径分类。
# 与仓库/语言无关的 diff 部分源自已独立审查的 bbtools-infra #50 影子候选
# scripts/ci/changed_files.py（sha256 bbe31710e256b9b9464fdbb363a677974b110a4046a3dc1bef3ccd2d9cf9e70c）；
# 分类规则为本仓内联实现（CI 不再引用共享 classify/result callee 链）。
"""从真实 git diff 计算受限 changed_files 列表，并完成路径分类。

只做两件事：
1. 把「真实仓库 diff」归一为仓库相对路径列表 + 有界事件对象；
2. 按本仓分类规则把变更集判为 docs-only / code / unknown，
   并按仓内「路径前缀 → ctest 测试名」映射产出 focused 测试名正则
   （无匹配输出空串，下游据此决定是否在 smoke 之后追加 focused profile）。

分类规则（路径 → doc | code；全集 doc 才判 docs-only，其余一律 code）：
- `CMakeLists.txt`、`.github/workflows/**`、`*.cmake`、`*.py` 一律判 code
  （`CMakeLists.txt` 虽是 `.txt` 后缀，属构建入口；workflows 与 CI 脚本改动可能
  改变构建/测试行为，绝不允许被 markdown 后缀或目录形状带成 docs-only）；
- `docs/` 前缀路径、`.md`/图片/`.txt` 等文档后缀、`LICENSE` 等根目录文书判 doc；
- 混合变更集（任一 code 路径）判 code；
- 变更集为空或 `classifier_status != ok` 判 unknown，保守执行全部。

保守原则：
- PR：三点 diff `origin/<base>...HEAD`；
- push：`before..sha`；首推（before 为空/全零）回退 `HEAD^..HEAD`；
- 任何无法确定的情形（未知 revision、diff 失败、三点 base 缺失）→
  changed_files=[]、classifier_status=unknown、classification=unknown，
  下游按「执行全部」处理，绝不擅自判绿；
- 变更集超出受限预算（文件数/字节数上限）时整集回退为空列表
  （classification=unknown→执行全部），**不裁剪成假子集**。

输出（写入 `$GITHUB_OUTPUT`，未设置时写 stdout，便于离线冒烟）：
  changed_files_json, classifier_status, classification, event_json,
  focused_regex

环境输入（由 workflow 注入；离线冒烟可用同名 env 覆盖）：
  EVENT_NAME, BASE_REF, SHA, BEFORE, REF_NAME, GITHUB_OUTPUT
"""
from __future__ import annotations

import json
import os
import subprocess
import sys

MAX_FILES = 3000
MAX_JSON_BYTES = 60000
ZERO_SHA = "0" * 40

# ---- 路径分类（本仓内联规则；唯一真源即本文件，配套单测 test_changed_files.py）----
DOC_SUFFIXES = (".md", ".png", ".jpg", ".jpeg", ".svg", ".gif", ".txt")
DOC_PREFIXES = ("docs/",)
DOC_BASENAMES = {"LICENSE", "NOTICE", "COPYING", "CODEOWNERS", "AUTHORS"}
# 后缀或位置像文档、但实际是构建/CI 入口：改它会改变构建或流水线行为，必须按
# code 处理。CMakeLists.txt 判 code 是本规则存在的第一动机（改动构建入口绝不允许
# 被打成 docs-only 放行）。
CODE_BASENAMES = {"CMakeLists.txt"}
CODE_SUFFIXES = (".cmake", ".py")
CODE_PREFIXES = (".github/workflows/",)


def classify_path(path: str) -> str:
    """单路径分类：doc 或 code。"""
    base = path.rsplit("/", 1)[-1]
    if base in CODE_BASENAMES:
        return "code"
    if path.startswith(CODE_PREFIXES):
        return "code"
    lowered = path.lower()
    if lowered.endswith(CODE_SUFFIXES):
        return "code"
    if path.startswith(DOC_PREFIXES):
        return "doc"
    if lowered.endswith(DOC_SUFFIXES):
        return "doc"
    if base in DOC_BASENAMES:
        return "doc"
    return "code"


def classify_changes(changed_files) -> str:
    """变更集分类：docs-only | code | unknown。"""
    if not changed_files:
        # 无变更数据视为 unknown，保守执行，不擅自判绿。
        return "unknown"
    if all(classify_path(p) == "doc" for p in changed_files):
        return "docs-only"
    return "code"


def classify_status(status: str, changed_files) -> str:
    """结合 classifier 状态：失败/未知一律 conservative unknown。"""
    if status != "ok":
        return "unknown"
    return classify_changes(changed_files)


# ---- affected path → focused ctest 名映射（本仓内联；唯一真源即本表，
# 配套单测 test_changed_files.py 校验每个映射名都在当前 ctest 注册集内）----
# 前缀按本仓源码模块划分（bbt/framework/<area>/、examples/<name>/），
# 值是该模块直接耦合的 ctest 名列表（与 tests/CMakeLists.txt 的 add_test 名一一
# 对应）。同一变更集命中多条前缀时取并集；无命中 → 空集 → 下游不追加 focused 步。
# 维护规则：新增源码模块/ctest 注册名时必须同步本表；docs/CI 配置文件不进表。
# bbt/framework/ 是 framework/include + framework/src 迁移后的并集布局：
# 根兜底段取旧 src 兜底（rpc_*）与旧 include 段（coapp_lifecycle、
# resource_lifecycle）的并集；旧 framework/ 前缀保留，供迁移前的存量分支
# 仍选到同一测试集。
DOMAIN_OBSERVABILITY_TESTS = (
    "framework.domain_and_observability",
    "framework.domain_drain_stop",
    "framework.domain_drain_uninstall",
    "framework.domain_competition_single",
    "framework.domain_competition_multiple",
    "framework.observability_blockers",
    "framework.observability_redaction",
    "framework.observability_slow_observer",
)

FOCUSED_MAP = (
    ("bbt/framework/ext/", ("framework.diag_correlator",)),
    ("bbt/framework/diagnostic/", ("framework.diagnostics", "framework.diag_correlator")),
    ("tests/Test_framework_diag_correlator.cc", ("framework.diag_correlator",)),
    ("tests/Test_framework_diagnostics.cc", ("framework.diagnostics",)),
    ("tests/Test_framework_core_assembly.cc", ("framework.core_assembly",)),
    ("tests/Test_framework_domain_and_observability.cc", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/Stats.hpp", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/internal/Registry.hpp", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/host/Registry.cc", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/host/CoApp.cc", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/host/InboundDispatcher.cc", DOMAIN_OBSERVABILITY_TESTS),
    ("bbt/framework/host/ObjectTasks.cc", DOMAIN_OBSERVABILITY_TESTS),
    ("tests/CMakeLists.txt", DOMAIN_OBSERVABILITY_TESTS),
    ("tests/Test_framework_coapp_lifecycle.cc", ("framework.coapp_lifecycle",)),
    ("tests/Test_framework_managed_tasks.cc", ("framework.managed_tasks",)),
    ("tests/Test_framework_component_resource.cc", ("framework.component_resource",)),
    ("tests/redis_component_probe.cc", ("framework.component_resource",)),
    ("tests/test_redis_component.py", ("framework.component_resource",)),
    ("tests/Test_framework_mongo_resource.cc", ("framework.mongo_resource",)),
    ("bbt/framework/RedisNetResource.", ("framework.component_resource",)),
    ("bbt/framework/MongoDbResource.", ("framework.mongo_resource",)),
    ("tests/host_runtime_probe.cc", ("framework.host_runtime",)),
    ("tests/test_host_runtime.py", ("framework.host_runtime",)),
    ("tests/rpc_wire.py",
     ("framework.host_runtime", "framework.component_resource",
      "examples.getvalue.xlang", "examples.getvalue.s2s", "examples.two_service",
      "examples.rpc_policy", "examples.lifecycle_matrix")),
    ("bbt/framework/HostRuntime.hpp", ("framework.host_runtime", "framework.public_surface_clean")),
    ("bbt/framework/internal/HostGate.hpp", ("framework.host_runtime",)),
    ("bbt/framework/host/ObjectTasks.cc", ("framework.managed_tasks",)),
    ("bbt/framework/host/CoApp.cc", ("framework.core_assembly", "framework.managed_tasks")),
    ("bbt/framework/host/Registry.cc", ("framework.core_assembly", "framework.managed_tasks")),
    ("bbt/framework/AppOptions.hpp", ("framework.managed_tasks", "framework.public_surface_clean")),
    ("tests/CMakeLists.txt", ("framework.diagnostics", "framework.diag_correlator",
                              "framework.core_assembly", "framework.host_runtime", "framework.managed_tasks",
                              "framework.component_resource", "framework.mongo_resource")),
    ("bbt/framework/actor/",
     ("framework.actor_mailbox", "framework.ordered_egress",
      "framework.ordered_ingress", "framework.ordered_ingress_rpc")),
    ("bbt/framework/host/",
     ("framework.coapp_lifecycle", "framework.host_runtime", "framework.inbound_http",
      "framework.request_context", "framework.close_gate",
      "framework.resource_lifecycle", "framework.shutdown",
      "framework.egress_request_phase")),
    ("bbt/framework/",
     ("framework.rpc_surface", "framework.rpc_codec",
      "framework.coapp_lifecycle", "framework.resource_lifecycle",
      "framework.rpc_matrix")),
    ("framework/src/actor/",
     ("framework.actor_mailbox", "framework.ordered_egress",
      "framework.ordered_ingress", "framework.ordered_ingress_rpc")),
    ("framework/src/host/",
     ("framework.coapp_lifecycle", "framework.inbound_http",
      "framework.request_context", "framework.close_gate",
      "framework.resource_lifecycle", "framework.shutdown",
      "framework.egress_request_phase")),
    ("framework/src/",
     ("framework.rpc_surface", "framework.rpc_codec",
      "framework.rpc_matrix")),
    ("framework/include/",
     ("framework.rpc_surface", "framework.rpc_codec",
      "framework.coapp_lifecycle", "framework.resource_lifecycle")),
    ("tests/",
     ("framework.rpc_xlang", "framework.rpc_matrix",
      "framework.getvalue_codec", "framework.public_surface_clean")),
    ("examples/getvalue/",
     ("framework.getvalue_codec", "framework.rpc_matrix",
      "examples.getvalue.xlang", "examples.getvalue.s2s")),
    ("examples/two_service/", ("examples.two_service",)),
    ("examples/rpc_policy/", ("examples.rpc_policy",)),
    ("examples/lifecycle_matrix/", ("examples.lifecycle_matrix",)),
    ("examples/component_services/", ("examples.component_services",)),
    # dual_service 示例无独立 ctest 注册（run_acceptance.sh 走 manual.yml 的
    # resource-acceptance），改动它时回退跑 getvalue 切片守护装配回归。
    ("examples/",
     ("examples.getvalue.xlang", "examples.getvalue.s2s")),
)


def focused_names(changed_files) -> set:
    """变更文件 → 直接耦合的 focused ctest 名集合（前缀命中取并集）。"""
    names = set()
    for path in changed_files or ():
        for prefix, tests in FOCUSED_MAP:
            if path.startswith(prefix):
                names.update(tests)
    return names


def focused_regex(changed_files) -> str:
    """变更文件 → ctest -R 正则（'^a\\.b$|^c\\.d$' 形）；无匹配 → ''。"""
    return "|".join(
        "^" + name.replace(".", "\\.") + "$"
        for name in sorted(focused_names(changed_files))
    )


# ---- 真实 diff 归一 ----
def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args], capture_output=True, text=True, check=False
    )


def valid_commit(rev: str) -> bool:
    return git("rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}").returncode == 0


def compute_range():
    """返回真实 diff 范围表达式；无法确定时返回 None（保守 unknown）。"""
    name = os.environ.get("EVENT_NAME", "")
    base = os.environ.get("BASE_REF", "")
    sha = os.environ.get("SHA", "")
    before = os.environ.get("BEFORE", "")
    if name == "pull_request":
        if not base:
            return None
        return f"origin/{base}...HEAD"
    if not before or before == ZERO_SHA:
        # 新分支首推：改用 HEAD^ 对比；根提交无法对比 → 保守 unknown
        return "HEAD^..HEAD" if valid_commit("HEAD^") else None
    # force-push 或 before 提交被 GC/不可达 → 保守 unknown
    if valid_commit(before) and sha:
        return f"{before}..{sha}"
    return None


def bounded_event() -> dict:
    name = os.environ.get("EVENT_NAME", "")
    if name == "pull_request":
        return {"name": "pull_request", "base_ref": os.environ.get("BASE_REF") or "main"}
    return {"name": "push", "head_ref": os.environ.get("REF_NAME", "")}


def emit(key: str, value: str) -> None:
    line = f"{key}={value}\n"
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(line)
    else:
        sys.stdout.write(line)


def main() -> int:
    diff_range = compute_range()
    files: list[str] = []
    status = "unknown"
    if diff_range is not None:
        proc = git("diff", "--name-only", diff_range)
        if proc.returncode == 0:
            files = [line for line in proc.stdout.splitlines() if line]
            status = "ok"

    payload = json.dumps(files, ensure_ascii=False)
    if len(files) > MAX_FILES or len(payload.encode("utf-8")) > MAX_JSON_BYTES:
        # 超预算：整集回退为空 → classification=unknown → 执行全部，保守不放绿
        payload = "[]"
        status = "over-budget"

    classification = classify_status(status, files if status == "ok" else [])

    emit("changed_files_json", payload)
    emit("classifier_status", status if status == "ok" else "unknown")
    emit("classification", classification)
    emit("event_json", json.dumps(bounded_event(), ensure_ascii=False))
    # focused 正则只在变更集真实已知时产出；unknown/超预算回退集为空 →
    # 空串，下游不追加 focused 步（unknown 已由 build_test 整 job 强跑兜底，
    # smoke 全量必跑，focused 只作增量加强而非放行依据）。
    emit("focused_regex", focused_regex(files if status == "ok" else []))
    return 0


if __name__ == "__main__":
    sys.exit(main())
