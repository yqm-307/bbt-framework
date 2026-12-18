# AGENTS.md — bbt-framework

## 工程定位与独有边界

可 fork 的 C++ 正式服务框架与工程脚手架（App/Service 基类、启动/生命周期、配置、注册发现、Stub 等分布式基础能力）。使用者在应用层开发业务，框架上游不硬编码具体产品业务；交付可 fork 后新增业务服务的工程，不以仅跑通示例替代；不承载具体业务接口、schema 或第三方协议适配实现（后者归 `bbtools-infra`）。

- **顶层目录**：`bbt/`（公共头与实现按模块并置，`bbt/framework/` 为框架库源码）、`tests/`、`examples/`、`docs/`、`scripts/`、`.github/`、`.config/`、`docker/`、`third-party/`（只固定公共规范 submodule，不放本仓实现或运行产物）；不新增顶层目录。
- **分层与源码契约**：应用依赖框架/所选扩展；扩展依赖框架公开扩展接口与 infra 能力；核心定义接口但不硬依赖具体扩展；扩展间依赖显式、无环、只用公开契约；框架核心不混在业务目录。框架库统一在 `bbt/framework/`（内部头在 `internal/`），公共 include 拼写 `<bbt/framework/...>` 与链接 target `bbt::framework` 是公开契约，不随目录调整改变。
- **协议接入与 fork 边界**：HTTP、RPC、MCP 和第三方适配只经 `bbtools-infra` 公开构建目标获得，禁止新增对旧 http/rpc/network/conet 的直接依赖；注册中心后端 adapter 归 infra，不默认自研注册中心服务。fork 中业务改动与框架/通用扩展改动隔离；不强制其他语言应用或 collab-services 成为本仓 fork；不预建空模块或万能协议/生成器平台。
- **上游依赖与交付验证特例**：上游契约未确定时不各猜一版，先做不依赖它的工作；复用上游须核对源码 SHA、模块与链接路径（tag 解析到 SHA，`/usr/local` 已安装不等于版本固定），只使用明确交接的候选快照，未发布文件不当可用依赖，依赖版本选择见 `docs/guides/development.md`「依赖版本选择」。非平凡框架交付须有可运行验证（干净 fork/隔离副本新增服务，验证构建、测试、启动、真实请求/错误/关闭）；测试优先动态端口与自有进程，共享服务须声明资源、复用/互斥和清理边界。

## 规范与真源入口

新 clone / worktree 先运行 `git submodule update --init --recursive`。优先级：**用户最新明确指令 > 本文与本仓 `docs/` > `third-party/bbtools-pub`**（冲突时以本仓为准并在交付中报告差异；单仓特例写回本仓）。

- **家族公共真源**：根路由 `third-party/bbtools-pub/README.md`；协作、主干可逆边界、提交规范、自驱独立审查与仓库卫生见 `third-party/bbtools-pub/docs/collaboration.md`；家族 C++ 约定见 `third-party/bbtools-pub/docs/cpp/`。

| 任务 | 本仓真源 |
|---|---|
| 架构与契约（architect） | `docs/architecture/distributed-framework-baseline.md`、同目录验收矩阵、`docs/architecture/framework-contract.md` |
| 编码约定与构建入口（engineer） | `docs/conventions.md`（源码布局、API 与格式本仓取值）、`README.md` |
| 编码与评审（复用上游规范） | 编写或审查调用上游仓的代码/示例时，须按 `deps.lock`（或当前显式消费版本）先读所复用仓库的 `AGENTS.md`、规范、公开头文件及同类既有示例，不得凭记忆或仅停留在封装宏表层；家族判据见 `third-party/bbtools-pub/docs/review.md`（含 R-402～R-409）与 `third-party/bbtools-pub/docs/cpp/coroutine.md`。 |
| 协程写法与宿主入口 | 按消费版本读 `bbtools-coroutine` 的 `docs/conventions.md` §7、`SyntaxMacro.hpp`、`RuntimeMacros.hpp`、`RuntimeMain.hpp` 与 `docs/guides/safety-check.md`（及 `bbtools-infra/examples/` 同类示例）；常规示例优先用 `BBTCO_MAIN*`（含透传 `argc/argv` 的 `BBTCO_MAIN_WITH_*ARGS*`），确需 native 参数预检或特殊宿主生命周期编排时用公开 `RuntimeMain::RunWithSetup*` 等入口；禁止应用自行驱动底层调度器或绕过语法糖，存量未迁移示例不得作为新增代码先例。 |
| 为已提交的 C++ 或 CMake 改动选测 | 先按 `third-party/bbtools-pub/docs/cpp/build-and-test.md` 的「用改动影响简报选测」确定范围，再按 `docs/guides/testing.md` 执行。 |
| 测试、审查、开发与 CI（qa / reviewer / workflow） | `docs/guides/testing.md`、`docs/guides/development.md`、`docs/guides/ci.md`（普通 PR 跑 smoke 与命中的 focused；本地门禁配置 `.config/lint.toml`、`.config/bbt-git-hooks`） |
| 协议与依赖政策 | 按消费版本读 `bbtools-infra` 的 `AGENTS.md` 与决策记录 |

## 常驻硬护栏

1. 非 `main` 功能分支内围绕明确任务的开发、测试、自驱独立审查、仓内既定门禁、`commit`、`push` 与开 PR 自主推进；**绝不直推 `main`、不自行合并或发布**（Merge 由用户审核或明确批准）。
2. 不覆盖他人已有未提交改动、不强制推送、不修改 `.env` 或泄露凭据、不终止他人进程。
3. 本地构建并发固定 `flock /tmp/bbt-build.lock cmake --build <dir> --parallel 2`（开启 ccache），测试 `ctest -j1`；禁止无参并行构建。
4. 其余家族拓扑、提交格式（Author 固定本机 `yqm-307`）、自驱独立审查触发范围（含本文件、公共契约与并发/寿命路径）及仓库卫生，一律遵循 `third-party/bbtools-pub/docs/collaboration.md`。
