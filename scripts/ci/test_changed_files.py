#!/usr/bin/env python3
"""changed_files.py 的分类规则与 result.py 的结果契约单元测试（仅标准库）。

分类用例集按 CI 骨架验收要求覆盖：CMakeLists.txt、*.cmake、*.py、
.github/workflows/** 判 code；纯 md/docs 判 docs-only；混合判 code；
空集/非 ok 状态判 unknown。

运行：
  PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v scripts/ci/test_changed_files.py
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import changed_files  # noqa: E402
import result as result_mod  # noqa: E402

ENV = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")


class ClassifyPathTests(unittest.TestCase):
    """单路径分类：doc | code。"""

    def test_cmake_lists_txt_is_code(self):
        # 构建入口绝不允许被 .txt 后缀带成 docs-only。
        for path in ("CMakeLists.txt", "tests/CMakeLists.txt",
                     "bbt/framework/CMakeLists.txt", "examples/getvalue/CMakeLists.txt"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_cmake_suffix_is_code(self):
        for path in ("cmake/NetworkOnly.cmake", "cmake/x.CMAKE"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_python_is_code(self):
        for path in ("scripts/ci/changed_files.py", "tests/rpc_xlang_run.py",
                     "examples/getvalue/getvalue_client.py"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_workflows_are_code(self):
        for path in (".github/workflows/ci.yml", ".github/workflows/x.yaml"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_markdown_and_docs_are_doc(self):
        for path in ("README.md", "docs/guides/ci.md", "docs/architecture/x.md",
                     "AGENTS.md", "CHANGELOG.txt", "docs/pic.png", "LICENSE"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "doc")

    def test_source_and_unknown_suffix_are_code(self):
        for path in ("bbt/framework/ExecutionPolicy.cc", "bbt/framework/x.hpp",
                     "scripts/local_build.sh", "deps.lock", "docker/Dockerfile",
                     "tests/Test_framework_rpc_surface.cc"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")


class ClassifyChangesTests(unittest.TestCase):
    """变更集分类：docs-only | code | unknown。"""

    def test_pure_docs_set_is_docs_only(self):
        self.assertEqual(
            changed_files.classify_changes(["docs/guides/ci.md", "README.md"]),
            "docs-only",
        )

    def test_empty_set_is_unknown(self):
        self.assertEqual(changed_files.classify_changes([]), "unknown")

    def test_mixed_set_is_code(self):
        # md + CMakeLists.txt 混合必须判 code（防止构建入口改动被文档带偏）。
        self.assertEqual(
            changed_files.classify_changes(["docs/a.md", "CMakeLists.txt"]),
            "code",
        )
        self.assertEqual(
            changed_files.classify_changes(["README.md", "scripts/ci/result.py"]),
            "code",
        )

    def test_status_not_ok_is_unknown(self):
        for status in ("failed", "unknown", "over-budget", ""):
            with self.subTest(status=status):
                self.assertEqual(
                    changed_files.classify_status(status, ["README.md"]), "unknown"
                )
        self.assertEqual(
            changed_files.classify_status("ok", ["README.md"]), "docs-only"
        )


def _registered_ctest_names():
    """从本仓 CMake 源提取 add_test(NAME <name> ...) 注册名（离线，不需构建树）。"""
    root = os.path.normpath(os.path.join(HERE, "..", ".."))
    names = set()
    for dirpath, _dirnames, filenames in os.walk(root):
        if os.path.basename(dirpath).startswith(("build", ".git", "workspace")):
            continue
        for filename in filenames:
            if filename != "CMakeLists.txt":
                continue
            with open(os.path.join(dirpath, filename), encoding="utf-8") as handle:
                for match in re.finditer(
                        r"add_test\s*\(\s*NAME\s+([A-Za-z0-9_.]+)", handle.read()):
                    names.add(match.group(1))
    return names


class FocusedMapTests(unittest.TestCase):
    """focused_regex 契约：路径→正则、无匹配→空串、映射名必须在 ctest 注册集内。"""

    def test_every_mapped_name_is_registered_in_cmake(self):
        registered = _registered_ctest_names()
        self.assertTrue(registered, "CMake 注册集不应为空")
        for prefix, tests in changed_files.FOCUSED_MAP:
            for name in tests:
                with self.subTest(prefix=prefix, name=name):
                    self.assertIn(name, registered,
                                  f"{prefix} 映射的 {name} 未在 CMake 注册")

    def test_changed_files_to_expected_regex(self):
        # 前缀是前缀匹配，父子前缀取并集：bbt/framework/host/ 命中 host 段
        # 的同时也命中兜底段 bbt/framework/（include+src 合并布局的并集选集）。
        cases = {
            ("bbt/framework/actor/ActorMailbox.cc",):
                "^framework\\.actor_mailbox$|^framework\\.coapp_lifecycle$|"
                "^framework\\.ordered_egress$|^framework\\.ordered_ingress$|"
                "^framework\\.ordered_ingress_rpc$|^framework\\.resource_lifecycle$|"
                "^framework\\.rpc_codec$|^framework\\.rpc_matrix$|"
                "^framework\\.rpc_surface$",
            ("bbt/framework/ExecutionPolicy.cc",):
                "^framework\\.coapp_lifecycle$|^framework\\.resource_lifecycle$|"
                "^framework\\.rpc_codec$|^framework\\.rpc_matrix$|"
                "^framework\\.rpc_surface$",
            ("bbt/framework/host/CoApp.cc",
             "bbt/framework/actor/ActorMailbox.cc"):
                "^framework\\.actor_mailbox$|^framework\\.close_gate$|"
                "^framework\\.coapp_lifecycle$|^framework\\.core_assembly$|"
                "^framework\\.domain_and_observability$|^framework\\.domain_competition_multiple$|"
                "^framework\\.domain_competition_single$|^framework\\.domain_drain_stop$|^framework\\.domain_drain_uninstall$|"
                "^framework\\.egress_request_phase$|^framework\\.host_runtime$|^framework\\.inbound_http$|^framework\\.managed_tasks$|"
                "^framework\\.observability_blockers$|^framework\\.observability_redaction$|^framework\\.observability_slow_observer$|"
                "^framework\\.ordered_egress$|"
                "^framework\\.ordered_ingress$|^framework\\.ordered_ingress_rpc$|"
                "^framework\\.request_context$|^framework\\.resource_lifecycle$|"
                "^framework\\.rpc_codec$|^framework\\.rpc_matrix$|"
                "^framework\\.rpc_surface$|^framework\\.shutdown$",
            ("examples/getvalue/getvalue_server.cc",):
                "^examples\\.getvalue\\.s2s$|^examples\\.getvalue\\.xlang$|"
                "^framework\\.getvalue_codec$|^framework\\.rpc_matrix$",
            ("examples/dual_service/driver_main.cc",):
                "^examples\\.getvalue\\.s2s$|^examples\\.getvalue\\.xlang$",
        }
        for paths, expected in cases.items():
            with self.subTest(paths=paths):
                self.assertEqual(changed_files.focused_regex(list(paths)), expected)

    def test_migrated_paths_cover_old_selection(self):
        # 目录迁移前后同一直接耦合模块的 focused 选集只增不减：合并布局下
        # 顶层/internal 前缀无法再区分头与实现，兜底段取旧 include+src 并集。
        pairs = [
            ("framework/src/actor/ActorMailbox.cc", "bbt/framework/actor/ActorMailbox.cc"),
            ("framework/src/host/CoApp.cc", "bbt/framework/host/CoApp.cc"),
            ("framework/src/ExecutionPolicy.cc", "bbt/framework/ExecutionPolicy.cc"),
            ("framework/src/MethodTable.cc", "bbt/framework/internal/MethodTable.cc"),
            ("framework/include/bbt/framework/App.hpp", "bbt/framework/App.hpp"),
            ("framework/include/bbt/framework/internal/Registry.hpp",
             "bbt/framework/internal/Registry.hpp"),
        ]
        for old_path, new_path in pairs:
            old_names = changed_files.focused_names([old_path])
            new_names = changed_files.focused_names([new_path])
            with self.subTest(old=old_path, new=new_path):
                self.assertTrue(old_names, f"{old_path} 旧映射不应为空")
                self.assertLessEqual(old_names, new_names,
                                     f"{new_path} 选集不应少于 {old_path}")
                # 只允许并表后的测试和 CoApp 直接耦合的装配、任务契约。
                extra = set()
                if new_path.endswith("/CoApp.cc"):
                    extra = {"framework.core_assembly", "framework.managed_tasks", *changed_files.DOMAIN_OBSERVABILITY_TESTS}
                elif new_path.endswith("/Registry.hpp"):
                    extra = set(changed_files.DOMAIN_OBSERVABILITY_TESTS)
                self.assertLessEqual(
                    new_names - old_names,
                    {"framework.coapp_lifecycle", "framework.resource_lifecycle",
                     "framework.rpc_matrix", "framework.host_runtime"} | extra)

    def test_host_and_renamed_tests_are_selected(self):
        for path, name in (
            ("tests/Test_framework_core_assembly.cc", "core_assembly"),
            ("tests/Test_framework_coapp_lifecycle.cc", "coapp_lifecycle"),
            ("tests/Test_framework_public_surface_clean.cc", "public_surface_clean"),
            ("tests/test_host_runtime.py", "host_runtime"),
            ("tests/host_runtime_probe.cc", "host_runtime"),
            ("tests/rpc_wire.py", "host_runtime"),
            ("bbt/framework/HostRuntime.hpp", "host_runtime"),
            ("bbt/framework/host/HostRuntime.cc", "host_runtime"),
            ("bbt/framework/internal/HostGate.hpp", "host_runtime"),
        ):
            with self.subTest(path=path):
                self.assertIn(f"framework.{name}", changed_files.focused_names([path]))

    def test_assembly_and_tasks_changes_select_the_registered_contracts(self):
        for path, names in (
            ("tests/Test_framework_managed_tasks.cc", {"framework.managed_tasks"}),
            ("tests/CMakeLists.txt", {"framework.managed_tasks"}),
            ("bbt/framework/host/ObjectTasks.cc", {"framework.managed_tasks"}),
            ("bbt/framework/host/CoApp.cc", {"framework.core_assembly", "framework.managed_tasks"}),
            ("bbt/framework/host/Registry.cc", {"framework.core_assembly", "framework.managed_tasks"}),
            ("bbt/framework/AppOptions.hpp", {"framework.managed_tasks", "framework.public_surface_clean"}),
            ("examples/component_services/component_services_run.py", {"examples.component_services"}),
        ):
            with self.subTest(path=path):
                self.assertLessEqual(names, changed_files.focused_names([path]))

    def test_domain_and_observability_sources_select_all_processes(self):
        expected = {
            "framework.domain_and_observability", "framework.domain_drain_stop",
            "framework.domain_drain_uninstall", "framework.domain_competition_single",
            "framework.domain_competition_multiple", "framework.observability_blockers",
            "framework.observability_redaction", "framework.observability_slow_observer",
        }
        for path in ("tests/Test_framework_domain_and_observability.cc", "tests/CMakeLists.txt",
                     "bbt/framework/Stats.hpp", "bbt/framework/internal/Registry.hpp",
                     "bbt/framework/host/CoApp.cc", "bbt/framework/host/Registry.cc",
                     "bbt/framework/host/InboundDispatcher.cc", "bbt/framework/host/ObjectTasks.cc"):
            with self.subTest(path=path):
                self.assertLessEqual(expected, changed_files.focused_names([path]))

    def test_unmatched_paths_yield_empty_string(self):
        for paths in (["docs/guides/ci.md"], ["README.md"],
                      [".github/workflows/ci.yml"], ["scripts/ci/result.py"],
                      ["deps.lock"], []):
            with self.subTest(paths=paths):
                self.assertEqual(changed_files.focused_regex(paths), "")

    def test_resource_changes_select_their_integration_test(self):
        resource_cases = {
            "component_resource": ("tests/Test_framework_component_resource.cc",
                                   "tests/redis_component_probe.cc", "tests/test_redis_component.py",
                                   "tests/rpc_wire.py", "bbt/framework/RedisNetResource.cc",
                                   "bbt/framework/RedisNetResource.hpp"),
            "mongo_resource": ("tests/Test_framework_mongo_resource.cc",
                               "bbt/framework/MongoDbResource.cc", "bbt/framework/MongoDbResource.hpp"),
        }
        resource_names = {f"framework.{name}" for name in resource_cases}
        for name, paths in resource_cases.items():
            for path in paths:
                with self.subTest(path=path):
                    self.assertEqual(changed_files.focused_names([path]) & resource_names,
                                     {f"framework.{name}"})
        self.assertLessEqual(resource_names, changed_files.focused_names(["tests/CMakeLists.txt"]))

    def test_shared_rpc_wire_selects_registered_example_drivers(self):
        expected = {"framework.rpc_xlang", "framework.host_runtime", "framework.component_resource",
                    "examples.getvalue.xlang", "examples.getvalue.s2s", "examples.two_service",
                    "examples.rpc_policy", "examples.lifecycle_matrix"}
        self.assertLessEqual(expected, changed_files.focused_names(["tests/rpc_wire.py"]))

    def test_regex_matches_exact_test_names(self):
        # 生成的正则必须精确锚定 ctest 名：re.fullmatch 通过、不匹配相似名。
        # examples/two_service/ 同时命中兜底段 examples/，正则含三段 alternation。
        regex = changed_files.focused_regex(["examples/two_service/x.cc"])
        self.assertEqual(
            regex,
            "^examples\\.getvalue\\.s2s$|^examples\\.getvalue\\.xlang$|"
            "^examples\\.two_service$")
        for name in ("examples.two_service", "examples.getvalue.s2s",
                     "examples.getvalue.xlang"):
            with self.subTest(name=name):
                self.assertRegex(name, regex)
        self.assertNotRegex("examples.two_service_extra", regex)
        self.assertNotRegex("framework.rpc_surface", regex)


class ChangedFilesRoutingTests(unittest.TestCase):
    """真实 git diff → GITHUB_OUTPUT 的路由（沿用既有口径，新增 classification 输出）。"""

    def _git(self, repo, *args):
        return subprocess.run(["git", "-C", repo, *args], env=ENV,
                              capture_output=True, text=True, check=False)

    def _init_repo(self, repo):
        self._git(repo, "init", "-q", "-b", "main")
        self._git(repo, "config", "user.email", "t@t")
        self._git(repo, "config", "user.name", "t")
        self._git(repo, "config", "commit.gpgsign", "false")

    def _commit(self, repo, relpath, content, message):
        full = os.path.join(repo, relpath)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as handle:
            handle.write(content)
        self._git(repo, "add", relpath)
        self._git(repo, "commit", "-q", "-m", message)
        return self._git(repo, "rev-parse", "HEAD").stdout.strip()

    def _run(self, repo, env_extra):
        out_path = os.path.join(repo, ".ci-output")
        env = dict(ENV, GITHUB_OUTPUT=out_path, **env_extra)
        proc = subprocess.run([sys.executable,
                               os.path.join(HERE, "changed_files.py")],
                              env=env, cwd=repo, capture_output=True, text=True)
        with open(out_path, encoding="utf-8") as handle:
            values = dict(line.split("=", 1)
                          for line in handle.read().splitlines() if "=" in line)
        return proc, values

    def test_push_code_change_classified_code(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "docs/a.md", "a", "docs")
            second = self._commit(repo, "bbt/framework/x.cc", "x", "code")
            proc, values = self._run(
                repo, {"EVENT_NAME": "push", "BEFORE": first, "SHA": second,
                       "REF_NAME": "main"})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classifier_status"], "ok")
            self.assertEqual(values["classification"], "code")
            self.assertEqual(json.loads(values["changed_files_json"]),
                             ["bbt/framework/x.cc"])

    def test_push_docs_change_classified_docs_only(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "x.cc", "x", "code")
            second = self._commit(repo, "docs/guides/ci.md", "d", "docs")
            proc, values = self._run(
                repo, {"EVENT_NAME": "push", "BEFORE": first, "SHA": second,
                       "REF_NAME": "main"})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classification"], "docs-only")

    def test_pr_cmake_change_is_code(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            base = self._commit(repo, "docs/a.md", "a", "base")
            self._git(repo, "update-ref", "refs/remotes/origin/main", base)
            self._git(repo, "checkout", "-q", "-b", "feat")
            head = self._commit(repo, "CMakeLists.txt", "c", "cmake")
            proc, values = self._run(
                repo, {"EVENT_NAME": "pull_request", "BASE_REF": "main", "SHA": head})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads(values["changed_files_json"]),
                             ["CMakeLists.txt"])
            self.assertEqual(values["classification"], "code")

    def test_unknown_range_is_conservative_unknown(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "bbt/framework/x.cc", "x", "one")
            proc, values = self._run(
                repo, {"EVENT_NAME": "push", "BEFORE": "f" * 40, "SHA": first})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["changed_files_json"], "[]")
            self.assertEqual(values["classifier_status"], "unknown")
            self.assertEqual(values["classification"], "unknown")


class ResultContractTests(unittest.TestCase):
    """result.py：必跑集失败闭合、docs-only 放行 optional 跳过、防全跳过变绿。"""

    def _eval(self, results, required, optional=(), classification="code"):
        return result_mod.evaluate(results, required, optional, classification)

    def test_all_success_is_success(self):
        out = self._eval({"changes": "success", "build": "success", "test": "success"},
                         ["changes"], ["build", "test"])
        self.assertEqual(out["verdict"], "success")
        self.assertEqual(out["failed"], [])

    def test_docs_only_optional_skipped_is_success(self):
        out = self._eval({"changes": "success", "build": "skipped", "test": "skipped"},
                         ["changes"], ["build", "test"], "docs-only")
        self.assertEqual(out["verdict"], "success")
        self.assertEqual(sorted(out["skipped"]), ["build", "test"])

    def test_code_optional_skipped_is_failure(self):
        out = self._eval({"changes": "success", "build": "skipped", "test": "success"},
                         ["changes"], ["build", "test"], "code")
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["build"])

    def test_unknown_classification_forbids_skip(self):
        out = self._eval({"changes": "success", "build": "skipped"},
                         ["changes"], ["build"], "unknown")
        self.assertEqual(out["verdict"], "failure")

    def test_required_non_success_is_failure(self):
        for status in ("failure", "cancelled", "skipped"):
            with self.subTest(status=status):
                out = self._eval({"changes": status, "build": "success"},
                                 ["changes"], ["build"])
                self.assertEqual(out["verdict"], "failure")

    def test_required_missing_is_failure(self):
        out = self._eval({"build": "success"}, ["changes"], ["build"])
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["changes"])

    def test_rejects(self):
        with self.assertRaises(result_mod.ContractError):
            self._eval({}, ["changes"], [])
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "success"}, [], [])  # 空 required 拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "success", "other": "success"},
                       ["changes"], [])  # 集合外 job 拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "bogus"}, ["changes"], [])  # 非法状态拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"a": "success"}, ["a"], ["a"])  # required/optional 重叠

    def test_cli_exit_codes(self):
        script = os.path.join(HERE, "result.py")

        def run(payload):
            return subprocess.run([sys.executable, script], input=payload,
                                  capture_output=True, text=True, env=ENV)

        ok = run(json.dumps({"results": {"changes": "success"},
                             "required": ["changes"], "classification": "code"}))
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
        self.assertEqual(json.loads(ok.stdout)["verdict"], "success")

        bad = run(json.dumps({"results": {"changes": "failure"},
                              "required": ["changes"], "classification": "code"}))
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(json.loads(bad.stdout)["verdict"], "failure")

        rejected = run("not json")
        self.assertEqual(rejected.returncode, 3)
        self.assertFalse(json.loads(rejected.stdout)["ok"])

        missing = run(json.dumps({"results": {}}))
        self.assertEqual(missing.returncode, 3)


if __name__ == "__main__":
    unittest.main()
