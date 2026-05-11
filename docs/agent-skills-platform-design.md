# Agent Skills 管理平台 —— 完整技术方案设计

> **版本**: v1.0  
> **日期**: 2026-05-11  
> **状态**: 待评审  

---

## 目录

1. [方案概述](#1-方案概述)
2. [整体架构](#2-整体架构)
3. [职责边界与通信契约](#3-职责边界与通信契约)
4. [数据库设计与存储方案](#4-数据库设计与存储方案)
5. [Skills 加载与执行机制](#5-skills-加载与执行机制)
6. [Skill 执行沙箱设计](#6-skill-执行沙箱设计)
7. [可观测性：Skill 脚本接入 SigNoz](#7-可观测性skill-脚本接入-signoz)
8. [向量召回与路由机制](#8-向量召回与路由机制)
9. [规则引擎](#9-规则引擎)
10. [版本管理与 A/B 实验](#10-版本管理与-ab-实验)
11. [热加载与配置下发](#11-热加载与配置下发)
12. [调试场景设计](#12-调试场景设计)
13. [扩展性与性能优化](#13-扩展性与性能优化)
14. [监控、告警与降级](#14-监控告警与降级)
15. [实施路线](#15-实施路线)
16. [附录：已知风险与决策记录](#16-附录已知风险与决策记录)

---

## 1. 方案概述

### 1.1 背景

当前 Agent 服务采用离线方式在代码仓库中存储 skills，每次 skills 优化或业务调整都需要重新部署服务。随着 skills 数量增长和团队规模扩大，这种模式面临以下痛点：

- 任何 skill 的文案/逻辑调整都需要走完整发布流程
- 多人协作时 skill 的版本冲突频繁
- 无法做 A/B 测试验证效果
- 出问题时无法快速回滚单个 skill

### 1.2 设计目标

| 目标 | 说明 |
|------|------|
| **热加载** | Skills 修改后无需重新部署 Agent 服务，秒级（SQS 通知）到 30s 级（轮询）生效 |
| **版本管理** | 支持 Skills 的版本控制、Canary 灰度、A/B/C/D 多路实验、一键回滚 |
| **集中管理** | 统一的 Skills 发布、审批、审计平台 |
| **安全隔离** | 沙箱执行 skill 脚本，防止恶意代码影响宿主 |
| **可观测性** | Skill 脚本内的日志和 trace 无缝接入 Agent 的 SigNoz |
| **低侵入** | Skill 作者使用标准 Python（logging + OTel），不依赖平台自研 SDK |

### 1.3 平台定位

> **Skills 管理平台是 Agent 系统的后端支持服务（控制面），不是独立中台。**

- **控制面**（Skills 管理平台）：负责 CRUD、版本管理、实验配置、规则配置、审批审计
- **数据面**（Agent 服务）：负责规则匹配、向量召回、LLM 决策、skill 执行、接入 SigNoz

两者通过**共享 DB + 事件通知**交互，Agent 持有只读权限。

---

## 2. 整体架构

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Skills 管理平台（控制面）                         │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐  ┌──────────────┐  ┌──────────┐  ┌───────────────┐   │
│  │ Web 管理界面  │  │ 审批工作流    │  │ 版本管理  │  │ 调试 API      │   │
│  └──────────────┘  └──────────────┘  └──────────┘  └───────────────┘   │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────┐  ┌───────────────┐   │
│  │ 实验配置     │  │ 规则配置      │  │ 审计日志  │  │ 权限管理      │   │
│  └──────────────┘  └──────────────┘  └──────────┘  └───────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
         │ 写入                              │ 发布事件通知
         ▼                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                            共享存储层                                     │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌───────────────────────┐              ┌────────────────────────────┐  │
│  │  RDS (元数据 + 配置)   │              │  S3 (Skills 内容)          │  │
│  │  - skills             │              │  - tar.gz 打包             │  │
│  │  - skill_experiments  │              │  - 版本目录结构             │  │
│  │  - skill_rules        │              │                            │  │
│  │  - config_versions    │              │                            │  │
│  │  - audit_log          │              │                            │  │
│  └───────────────────────┘              └────────────────────────────┘  │
│                                                                         │
│  ┌───────────────────────┐                                              │
│  │  SQS (事件通知)        │  ← 仅做"有变更，请查询"的加速信号            │
│  └───────────────────────┘                                              │
└─────────────────────────────────────────────────────────────────────────┘
         │ 只读（视图）+ 事件监听                │ 下载
         ▼                                      ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                        Agent 服务集群（数据面）                           │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌────────────┐  ┌────────────┐  ┌──────────────┐  ┌────────────────┐  │
│  │ 规则引擎   │  │ 向量召回    │  │ LLM 路由决策  │  │ 执行引擎       │  │
│  │(AC自动机)  │  │(FAISS+RRF) │  │(Structured)  │  │(沙箱+FD桥)    │  │
│  └────────────┘  └────────────┘  └──────────────┘  └────────────────┘  │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │              三级缓存 + Config Version 管理                        │   │
│  │  L1: 内存（SkillMeta+版本）  →  L2: 磁盘缓存  →  L3: S3 源       │   │
│  └──────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │              SigNoz（OTel Collector → ClickHouse）                 │   │
│  │              Agent 全链路 trace + skill 执行 trace/log             │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 3. 职责边界与通信契约

### 3.1 控制面（Skills 管理平台）职责

| 职责 | 说明 |
|------|------|
| Skills CRUD | 创建、编辑、上传、删除 skill |
| 版本发布 | 状态流转（draft → testing → published → deprecated） |
| 实验配置 | 创建/停止 A/B 实验，配置 bucket range |
| 规则配置 | 敏感词、关键词路由、正则触发的 CRUD |
| 审批审计 | 发布审批、操作审计日志 |
| 调试接口 | 供开发者临时验证 skill 效果 |
| 配置版本 | 维护单调递增的 `config_version` |

### 3.2 数据面（Agent 服务）职责

| 职责 | 说明 |
|------|------|
| 配置加载 | 轮询 config_version + 监听 SQS 加速通知 |
| 规则匹配 | 内存中 AC 自动机 + 正则匹配 |
| 向量召回 | FAISS 索引 + 多路融合 |
| LLM 决策 | Structured output 选 skill + 参数 |
| 实验分桶 | 基于 user_id + bucket range 选版本 |
| 沙箱执行 | gVisor/bwrap 隔离 + FD 多通道 |
| 可观测性 | OTel SDK + SigNoz，全链路 trace |

### 3.3 通信契约

#### 3.3.1 Agent 读取配置的方式

```
┌─────────────────────────────────────────────────────┐
│  Agent 启动                                          │
│  → 全量拉取 snapshot (config_version=latest)        │
│  → 订阅 SQS 队列                                    │
│                                                     │
│  稳态运行                                            │
│  → 每 30s 查 config_version 是否变化                 │
│  → SQS 收到通知时立即查一次（加速信号）               │
│  → 仅 config_version 变化时拉全量                    │
└─────────────────────────────────────────────────────┘
```

#### 3.3.2 config_version 表

```sql
CREATE TABLE config_versions (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    version BIGINT NOT NULL,                -- 单调递增
    change_type ENUM('skill','rule','experiment') NOT NULL,
    change_detail JSON,                     -- {"skill_key":"search_web","action":"publish","version":3}
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_version (version)
);
```

Agent 只需一个查询判断是否需要更新：
```sql
SELECT MAX(version) FROM config_versions;
```

#### 3.3.3 Agent 只读视图

```sql
-- Agent 使用的只读视图，屏蔽内部字段
CREATE VIEW v_agent_skills AS
SELECT skill_key, version, name, description, parameters, entry, type, tags, 
       s3_path, checksum, status
FROM skills WHERE status IN ('published', 'testing');

CREATE VIEW v_agent_rules AS
SELECT id, rule_type, priority, pattern, action, target_skill_key, response_template
FROM skill_rules WHERE status = 'active';

CREATE VIEW v_agent_experiments AS
SELECT e.skill_key, e.experiment_name, e.status, e.experiment_type,
       v.variant_id, v.skill_version, v.bucket_ranges, v.is_holdout
FROM skill_experiments e
JOIN experiment_variants v ON e.id = v.experiment_id
WHERE e.status = 'active';
```

#### 3.3.4 SQS 消息格式

```json
{
  "event_type": "config_changed",
  "config_version": 42,
  "timestamp": "2026-05-11T10:00:00Z"
}
```

**注意**：SQS 消息不携带 payload，仅做通知。Agent 收到后查 config_version 决定是否拉取。SQS 挂了不影响正确性，只影响生效延迟（退化为 30s 轮询）。

---


## 4. 数据库设计与存储方案

### 4.1 核心表结构

#### Skills 主表

```sql
CREATE TABLE skills (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    skill_key VARCHAR(128) NOT NULL,
    version INT NOT NULL,
    name VARCHAR(256) NOT NULL,
    description TEXT,
    parameters JSON,                    -- JSON Schema 格式的参数定义
    entry VARCHAR(256) NOT NULL,        -- 入口文件名（如 run.py）
    type ENUM('script','markdown','api_call') DEFAULT 'script',
    tags JSON,                          -- 标签数组 ["weather","api"]
    s3_path VARCHAR(512) NOT NULL,      -- S3 存储路径
    checksum VARCHAR(64) NOT NULL,      -- SHA-256 完整性校验
    status ENUM('draft','testing','published','deprecated') DEFAULT 'draft',
    embedding_model_version VARCHAR(64),-- 生成 embedding 时使用的模型版本
    owner VARCHAR(128),                 -- 创建者/负责人
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    published_at TIMESTAMP NULL,
    UNIQUE KEY uk_key_version (skill_key, version),
    INDEX idx_status_key (status, skill_key),
    INDEX idx_owner (owner)
);
```

#### 版本序列表（解决并发竞争）

```sql
CREATE TABLE skill_version_sequences (
    skill_key VARCHAR(128) PRIMARY KEY,
    current_version INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- 获取下一版本号的原子操作：
-- UPDATE skill_version_sequences SET current_version = current_version + 1 WHERE skill_key = ?;
-- SELECT current_version FROM skill_version_sequences WHERE skill_key = ?;
```

#### 实验表（多路 A/B/C/D 支持）

```sql
CREATE TABLE skill_experiments (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    skill_key VARCHAR(128) NOT NULL,
    experiment_name VARCHAR(128) NOT NULL,
    experiment_type ENUM('canary','a_b_test') DEFAULT 'a_b_test',
    status ENUM('active','stopped','auto_stopped') DEFAULT 'active',
    guardrail_config JSON,              -- {"max_error_rate_ratio": 2.0, "max_p95_ratio": 1.5}
    start_at TIMESTAMP,
    end_at TIMESTAMP,
    auto_stopped_at TIMESTAMP NULL,
    auto_stop_reason VARCHAR(512),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_skill_status (skill_key, status),
    UNIQUE KEY uk_active_experiment (skill_key, status)  -- 同一 skill 最多一个 active 实验
);

CREATE TABLE experiment_variants (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    experiment_id BIGINT NOT NULL,
    variant_id VARCHAR(32) NOT NULL,    -- 'control', 'treatment_a', 'treatment_b'
    skill_version INT NOT NULL,
    bucket_ranges JSON NOT NULL,        -- [[0,50]] 或 [[0,30],[60,70]]，左闭右开
    is_holdout BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (experiment_id) REFERENCES skill_experiments(id),
    UNIQUE KEY uk_exp_variant (experiment_id, variant_id)
);
```

#### 规则引擎表

```sql
CREATE TABLE skill_rules (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    rule_type ENUM('sensitive_block','keyword_trigger','regex_trigger'),
    priority INT DEFAULT 100,           -- 数字越小优先级越高
    pattern TEXT NOT NULL,              -- 关键词或正则表达式
    action ENUM('block','route','warn') DEFAULT 'route',
    target_skill_key VARCHAR(128),      -- action=route 时使用
    response_template TEXT,             -- action=block 时的固定回复
    status ENUM('active','disabled') DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_type_priority (rule_type, priority)
);
```

#### 审计日志表

```sql
CREATE TABLE skill_audit_log (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    operator VARCHAR(128) NOT NULL,
    action ENUM('create','update','publish','deprecate','delete',
                'experiment_start','experiment_stop','rule_change') NOT NULL,
    target_type ENUM('skill','experiment','rule') NOT NULL,
    target_id VARCHAR(128),
    detail JSON,                         -- 变更详情
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_operator_time (operator, created_at),
    INDEX idx_target (target_type, target_id)
);
```

### 4.2 S3 存储结构

```
s3://skills-bucket/
├── search_web/
│   ├── v1.tar.gz
│   ├── v2.tar.gz
│   └── v3.tar.gz
├── send_email/
│   ├── v1.tar.gz
│   └── v2.tar.gz
└── weather_query/
    └── v1.tar.gz
```

**S3 路径命名约定**：`s3://skills-bucket/{skill_key}/v{version}.tar.gz`

> 路径由 `skill_key` + `version` 确定性生成，不需要在 DB 里额外存储（避免数据漂移）。`skills.s3_path` 字段保留作为冗余校验。

每个 tar.gz 包内结构：
```
search_web_v3.tar.gz
├── skill.yaml               # 元数据文件（供管理平台解析）
├── run.py                   # 入口脚本
├── utils/
│   ├── parser.py
│   └── http.py
├── prompts/
│   └── system.md
└── requirements.txt         # 依赖声明（仅限受控基础依赖集）
```

### 4.3 发布一致性保证

**发布流程状态机**：

```
           上传 S3
              │
              ▼
   ┌─── status=uploading ───┐
   │                         │
   │ checksum 校验通过        │ 校验失败 / 超时
   │                         │
   ▼                         ▼
status=draft              删除 S3 孤儿
   │
   │ 开发者手动提交审批
   ▼
status=testing (可用于调试/canary)
   │
   │ 审批通过 / canary 通过
   ▼
status=published
   │
   │ 新版本发布 / 手动下线
   ▼
status=deprecated
```

**双写一致性方案**：

1. 先上传 S3，写入 `status=uploading`（原子操作：INSERT，唯一键保证幂等）
2. 上传完成后校验 checksum
3. 校验通过 → UPDATE `status=draft`
4. 校验失败 / 上传超时 → 后台 Worker 每 5 分钟扫描 `status=uploading AND created_at < NOW() - INTERVAL 10 MINUTE`，清理孤儿（删 S3 + 删 DB 记录）
5. 只有 `status IN ('published', 'testing')` 的 skill 对 Agent 可见

---

## 5. Skills 加载与执行机制

### 5.1 加载器架构

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional
import time

@dataclass
class SkillMeta:
    key: str
    name: str
    description: str
    version: int
    parameters: dict              # JSON Schema 格式
    entry: str
    type: str                     # script / markdown / api_call
    tags: list[str]
    s3_path: str
    checksum: str
    embedding_model_version: str

@dataclass
class LoadedSkill:
    """内存中已加载的 skill 完整信息"""
    meta: SkillMeta
    local_dir: str
    entry_abs_path: str
    content: Optional[str] = None     # markdown 类型直接缓存内容
    loaded_at: float = field(default_factory=time.time)
```

### 5.2 三级缓存系统

```python
import os, hashlib, fcntl, shutil, tempfile, tarfile

class ThreeLevelCache:
    """
    L1: 内存缓存（LoadedSkill 对象，包含路径和元数据）
    L2: 本地磁盘缓存（解压后的 skill 目录，保留最近 3 个版本）
    L3: S3 源存储
    """
    def __init__(self, s3_client, cache_dir="/tmp/skill_cache", max_versions=3):
        self.s3 = s3_client
        self.cache_dir = cache_dir
        self.max_versions = max_versions
        self.mem_cache: dict[str, LoadedSkill] = {}  # skill_key -> LoadedSkill
        os.makedirs(cache_dir, exist_ok=True)

    def get(self, skill: SkillMeta) -> LoadedSkill:
        # === L1: 内存 ===
        cached = self.mem_cache.get(skill.key)
        if cached and cached.meta.version == skill.version:
            return cached

        # === L2: 磁盘 ===
        local_dir = os.path.join(self.cache_dir, skill.key, f"v{skill.version}")
        ready_marker = os.path.join(local_dir, ".ready")
        if os.path.exists(ready_marker):
            loaded = self._build_loaded_skill(skill, local_dir)
            self.mem_cache[skill.key] = loaded
            return loaded

        # === L3: 从 S3 下载 ===
        loaded = self._download_and_extract(skill)
        self.mem_cache[skill.key] = loaded
        self._evict_old_versions(skill.key)
        return loaded

    def _download_and_extract(self, skill: SkillMeta) -> LoadedSkill:
        """原子下载：先写临时目录，校验 checksum，再 rename 到正式路径"""
        target_dir = os.path.join(self.cache_dir, skill.key, f"v{skill.version}")
        lock_path = os.path.join(self.cache_dir, skill.key, f".lock_v{skill.version}")
        
        os.makedirs(os.path.dirname(lock_path), exist_ok=True)
        
        # 文件锁防止并发解压
        with open(lock_path, 'w') as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                # Double-check（可能其他进程已完成）
                if os.path.exists(os.path.join(target_dir, ".ready")):
                    return self._build_loaded_skill(skill, target_dir)
                
                # 下载到临时目录
                tmp_dir = tempfile.mkdtemp(prefix="skill_", dir=self.cache_dir)
                tar_path = os.path.join(tmp_dir, "skill.tar.gz")
                
                self.s3.download_file(skill.s3_path, tar_path)
                
                # 校验 checksum
                actual_checksum = self._sha256(tar_path)
                if actual_checksum != skill.checksum:
                    shutil.rmtree(tmp_dir)
                    raise RuntimeError(f"Checksum mismatch: expected={skill.checksum}, actual={actual_checksum}")
                
                # 解压
                extract_dir = os.path.join(tmp_dir, "extracted")
                with tarfile.open(tar_path) as tf:
                    tf.extractall(extract_dir)
                
                # 原子 rename 到目标路径
                if os.path.exists(target_dir):
                    shutil.rmtree(target_dir)
                os.rename(extract_dir, target_dir)
                
                # 写 ready marker
                with open(os.path.join(target_dir, ".ready"), 'w') as f:
                    f.write(str(time.time()))
                
                shutil.rmtree(tmp_dir, ignore_errors=True)
                return self._build_loaded_skill(skill, target_dir)
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)

    def invalidate(self, skill_key: str):
        """强制驱逐缓存（用于 deprecated 回滚场景）"""
        self.mem_cache.pop(skill_key, None)

    def _build_loaded_skill(self, skill: SkillMeta, local_dir: str) -> LoadedSkill:
        entry_path = os.path.join(local_dir, skill.entry)
        content = None
        if skill.type == "markdown":
            with open(entry_path, 'r') as f:
                content = f.read()
        return LoadedSkill(
            meta=skill, local_dir=local_dir,
            entry_abs_path=entry_path, content=content
        )

    def _evict_old_versions(self, skill_key: str):
        """保留最近 N 个版本，清理老版本磁盘缓存"""
        skill_dir = os.path.join(self.cache_dir, skill_key)
        if not os.path.exists(skill_dir):
            return
        versions = sorted([
            d for d in os.listdir(skill_dir) 
            if d.startswith("v") and os.path.isdir(os.path.join(skill_dir, d))
        ], key=lambda x: int(x[1:]), reverse=True)
        for old in versions[self.max_versions:]:
            shutil.rmtree(os.path.join(skill_dir, old), ignore_errors=True)

    @staticmethod
    def _sha256(filepath: str) -> str:
        h = hashlib.sha256()
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(8192), b''):
                h.update(chunk)
        return h.hexdigest()
```

---


## 6. Skill 执行沙箱设计

### 6.1 沙箱选型

| 级别 | 方案 | 启动耗时 | 安全级别 | 适用场景 |
|------|------|----------|---------|---------|
| A | `bubblewrap (bwrap)` + seccomp | 5-10ms | 中 | Skills 全部来自内部团队 |
| B | **gVisor (runsc)** | 50-100ms | 高 | **默认推荐** |
| C | Firecracker microVM | 125ms | 极高 | 第三方 skills |
| D | WebAssembly (Wasmtime) | 1ms | 高 | Skills 用 Rust/Go |

**推荐方案**：起步用 bubblewrap（开发阶段简单），生产切 gVisor。

### 6.2 沙箱安全约束

```yaml
# sandbox_policy.yaml
network:
  mode: none                    # 默认禁止网络（需要时白名单放行）
  allowed_hosts: []             # 可选白名单

filesystem:
  read_only:
    - /usr/lib
    - /usr/local/lib/python3.11
    - ${SKILL_DIR}              # skill 代码目录（只读）
  read_write:
    - /tmp/skill_workspace      # 临时工作区（执行完清理）
  denied:
    - /etc
    - /proc
    - /sys
    - ${AGENT_HOME}

resources:
  max_cpu_seconds: 30
  max_memory_mb: 512
  max_pids: 50
  max_file_size_mb: 10

env_whitelist:                   # 只传递白名单环境变量
  - SKILL_PARAMS
  - SKILL_DIR
  - TRACEPARENT
  - SKILL_RESULT_FD
  - SKILL_TELEMETRY_FD
  - SKILL_MOCK_MODE
  - SKILL_DEBUG_MODE
```

### 6.3 多 FD 通道设计

**核心原则**：结果、遥测、stdout 严格分离，避免解析混乱。

```
┌─────────────────────────────────────────────────┐
│ Sandbox 子进程                                   │
│                                                 │
│   fd=1 (stdout)   → skill 作者的 print 输出      │  → Agent 采集为 raw log
│   fd=2 (stderr)   → 异常栈 / 错误输出            │  → Agent 采集为 error log
│   fd=3 (result)   → runtime 写入结构化结果 JSON   │  → Agent 读取作为业务返回
│   fd=4 (telemetry)→ logging handler + OTel span  │  → Agent 转发到 SigNoz
│                                                 │
└─────────────────────────────────────────────────┘
```

### 6.4 执行引擎实现

```python
import subprocess, os, json, asyncio, struct
from opentelemetry.propagate import inject

class SandboxExecutor:
    def __init__(self, cache: ThreeLevelCache, timeout: int = 30):
        self.cache = cache
        self.timeout = timeout

    async def execute(self, skill: LoadedSkill, params: dict, 
                      user_id: str, debug_mode: bool = False,
                      mock_mode: bool = False) -> dict:
        if skill.meta.type == "markdown":
            return {"status": "ok", "result": skill.content}
        
        if skill.meta.type == "script":
            return await self._run_in_sandbox(skill, params, user_id, debug_mode, mock_mode)
        
        raise ValueError(f"Unknown skill type: {skill.meta.type}")

    async def _run_in_sandbox(self, skill: LoadedSkill, params: dict,
                               user_id: str, debug_mode: bool,
                               mock_mode: bool) -> dict:
        # 创建管道
        result_r, result_w = os.pipe()
        telemetry_r, telemetry_w = os.pipe()

        # 注入 trace context
        carrier = {}
        inject(carrier)

        env = {
            "SKILL_PARAMS": json.dumps(params),
            "USER_ID": user_id,
            "SKILL_DIR": skill.local_dir,
            "TRACEPARENT": carrier.get("traceparent", ""),
            "SKILL_RESULT_FD": str(result_w),
            "SKILL_TELEMETRY_FD": str(telemetry_w),
            "SKILL_DEBUG_MODE": "1" if debug_mode else "0",
            "SKILL_MOCK_MODE": "1" if mock_mode else "0",
            "PYTHONPATH": skill.local_dir,
        }

        # 启动沙箱子进程
        proc = await asyncio.create_subprocess_exec(
            "bwrap",  # 或 runsc (gVisor)
            "--ro-bind", skill.local_dir, "/skill",
            "--tmpfs", "/tmp",
            "--unshare-net",   # 网络隔离
            "--unshare-pid",   # PID 隔离
            "--die-with-parent",
            "--",
            "python", "-m", "runtime.bootstrap",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            pass_fds=(result_w, telemetry_w),
        )
        
        # 父进程关闭写端
        os.close(result_w)
        os.close(telemetry_w)

        # 异步处理遥测数据
        telemetry_task = asyncio.create_task(
            self._drain_telemetry(telemetry_r, skill.meta)
        )

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=self.timeout
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return {"status": "error", "error_type": "timeout",
                    "error_message": f"Skill execution exceeded {self.timeout}s"}
        finally:
            telemetry_task.cancel()
            os.close(telemetry_r)

        # 读取结果
        result_bytes = self._read_fd(result_r)
        os.close(result_r)

        if proc.returncode != 0:
            return {"status": "error", "error_type": "execution_failed",
                    "error_message": stderr.decode()[:2000]}

        try:
            return json.loads(result_bytes)
        except json.JSONDecodeError:
            return {"status": "error", "error_type": "invalid_output",
                    "error_message": "Skill returned non-JSON result"}

    async def _drain_telemetry(self, fd: int, skill_meta: SkillMeta):
        """异步读取遥测数据并转发到 SigNoz"""
        loop = asyncio.get_event_loop()
        reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(reader)
        transport, _ = await loop.connect_read_pipe(lambda: protocol, os.fdopen(fd, 'rb'))
        
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                self._forward_to_otel(line, skill_meta)
        except asyncio.CancelledError:
            pass
        finally:
            transport.close()

    def _forward_to_otel(self, line: bytes, skill_meta: SkillMeta):
        """将 skill 内部的 log/span 数据转发到 Agent 的 OTel exporter"""
        # 解析 NDJSON 格式的遥测事件，作为当前 trace 的 child 发出
        pass  # 具体实现见第 7 章

    @staticmethod
    def _read_fd(fd: int, max_size: int = 10 * 1024 * 1024) -> bytes:
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, 8192)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > max_size:
                raise RuntimeError("Skill output exceeds max size")
        return b''.join(chunks)
```

### 6.5 依赖管理策略

| 方案 | 优点 | 缺点 | 适用 |
|------|------|------|------|
| 基础依赖集（白名单） | 零冷启动、简单 | 限制作者 | **默认推荐** |
| venv 打包进 tar.gz | 灵活 | 包体大、冷启动慢 | 特殊场景 |
| 发布时构建 Docker 镜像 | 最灵活 | 复杂度高 | Skills > 1000 时考虑 |

**默认策略**：平台定义一个受控基础依赖集（类似 Lambda Layer），所有 skills 共用：

```
# base_requirements.txt（平台维护）
requests==2.31.0
httpx==0.27.0
pydantic==2.6.0
beautifulsoup4==4.12.0
jinja2==3.1.3
PyYAML==6.0.1
numpy==1.26.0
opentelemetry-api==1.24.0      # 仅 API（不含 SDK）
```

超出白名单的依赖需要走审批。

---

## 7. 可观测性：Skill 脚本接入 SigNoz

### 7.1 核心设计原则

| 原则 | 说明 |
|------|------|
| **零 SDK 侵入** | Skill 作者使用标准 Python logging + 可选 OTel API |
| **运行时注入** | Runtime bootstrap 在 import skill 前装好 handler 和 instrumentation |
| **FD Bridge** | 遥测数据走 fd=4，不走网络，沙箱可完全禁止出站 |
| **Agent 统一代发** | 所有遥测由 Agent 父进程统一发送到 SigNoz |
| **强制属性注入** | skill.key, skill.version 等由 runtime 自动注入，作者无法篡改 |

### 7.2 Skill 作者视角（约定文档）

```python
# ========== Skill 开发约定 ==========
# 1. 入口函数：main(params: dict) -> dict
# 2. 日志：使用标准 logging 模块
# 3. Tracing（可选）：使用 opentelemetry.trace.get_tracer(__name__)
# 4. 禁止：logging.basicConfig()（会被 runtime 覆盖）
# 5. 返回值必须是 JSON 可序列化的 dict

import logging
import requests
from opentelemetry import trace  # 可选

logger = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)  # 可选

def main(params: dict) -> dict:
    """skill 入口函数"""
    logger.info("Fetching weather for city=%s", params.get("city"))
    
    # 自动被 OTel auto-instrumentation 追踪
    resp = requests.get("https://api.weather.com/v1/forecast", params=params)
    
    # 可选：手动打 span
    with tracer.start_as_current_span("parse_response"):
        data = resp.json()
        result = {"forecast": data["daily"][0]}
    
    logger.info("Done, forecast=%s", result["forecast"])
    return result
```

**本地开发**：skill 作者在本地跑 `python run.py` 也能正常执行（日志输出到 console，无 OTel export），不依赖平台任何组件。

### 7.3 Runtime Bootstrap 实现

```python
# runtime/bootstrap.py
# 这个文件由平台维护，在沙箱内 skill 代码之前执行

import os, sys, json, time, logging, importlib

# ====== 常量 ======
RESULT_FD = int(os.environ["SKILL_RESULT_FD"])
TELEMETRY_FD = int(os.environ["SKILL_TELEMETRY_FD"])
TRACEPARENT = os.environ.get("TRACEPARENT", "")
SKILL_DIR = os.environ["SKILL_DIR"]
SKILL_PARAMS = json.loads(os.environ.get("SKILL_PARAMS", "{}"))
DEBUG_MODE = os.environ.get("SKILL_DEBUG_MODE", "0") == "1"
MOCK_MODE = os.environ.get("SKILL_MOCK_MODE", "0") == "1"


# ====== Step 1: 配置 OTel TracerProvider ======
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.propagate import extract

# 自定义 exporter：写到 fd=4
from runtime.fd_exporter import FdSpanExporter, FdLogHandler

provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(FdSpanExporter(TELEMETRY_FD)))
trace.set_tracer_provider(provider)

# 从环境变量恢复 trace context（与 Agent 父进程关联）
parent_ctx = extract({"traceparent": TRACEPARENT})


# ====== Step 2: 配置 logging handler ======
root_logger = logging.getLogger()
root_logger.handlers.clear()
root_logger.addHandler(FdLogHandler(TELEMETRY_FD))
root_logger.setLevel(logging.DEBUG if DEBUG_MODE else logging.INFO)


# ====== Step 3: Auto-instrumentation（猴子补丁，社区维护） ======
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.urllib import URLLibInstrumentor

RequestsInstrumentor().instrument()
HTTPXClientInstrumentor().instrument()
URLLibInstrumentor().instrument()


# ====== Step 4: 加载并执行 skill ======
sys.path.insert(0, SKILL_DIR)

with trace.get_tracer("skill.runtime").start_as_current_span(
    "skill.execute", context=parent_ctx
) as root_span:
    # 注入强制属性（skill 作者无法篡改）
    root_span.set_attribute("skill.key", os.path.basename(SKILL_DIR).split("/")[0])
    root_span.set_attribute("skill.debug_mode", DEBUG_MODE)
    root_span.set_attribute("skill.mock_mode", MOCK_MODE)
    
    try:
        skill_module = importlib.import_module("run")
        result = skill_module.main(SKILL_PARAMS)
        
        root_span.set_attribute("skill.status", "ok")
        
        # 结果写 fd=3
        os.write(RESULT_FD, json.dumps({
            "status": "ok",
            "result": result
        }).encode())
        
    except Exception as e:
        root_span.set_attribute("skill.status", "error")
        root_span.record_exception(e)
        
        os.write(RESULT_FD, json.dumps({
            "status": "error",
            "error_type": type(e).__name__,
            "error_message": str(e),
        }).encode())
        
        sys.exit(1)
    finally:
        os.close(RESULT_FD)
        # flush 所有 span
        provider.force_flush()
        os.close(TELEMETRY_FD)
```

### 7.4 FD Exporter 实现

```python
# runtime/fd_exporter.py
import os, json, time, logging
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

class FdSpanExporter(SpanExporter):
    """将 span 以 NDJSON 格式写入指定 fd"""
    
    def __init__(self, fd: int):
        self.fd = fd

    def export(self, spans) -> SpanExportResult:
        for span in spans:
            event = {
                "type": "span",
                "timestamp": span.start_time,
                "duration_ns": span.end_time - span.start_time if span.end_time else 0,
                "trace_id": format(span.context.trace_id, '032x'),
                "span_id": format(span.context.span_id, '016x'),
                "parent_span_id": format(span.parent.span_id, '016x') if span.parent else None,
                "name": span.name,
                "status": span.status.status_code.name,
                "attributes": dict(span.attributes) if span.attributes else {},
                "events": [
                    {"name": e.name, "attributes": dict(e.attributes) if e.attributes else {}}
                    for e in span.events
                ] if span.events else [],
            }
            os.write(self.fd, (json.dumps(event) + "\n").encode())
        return SpanExportResult.SUCCESS

    def shutdown(self):
        pass


class FdLogHandler(logging.Handler):
    """将 logging 输出以 NDJSON 格式写入指定 fd"""
    
    def __init__(self, fd: int):
        super().__init__()
        self.fd = fd

    def emit(self, record):
        try:
            # 尝试获取当前 trace context
            from opentelemetry import trace as otrace
            current_span = otrace.get_current_span()
            ctx = current_span.get_span_context() if current_span else None
            
            event = {
                "type": "log",
                "timestamp": record.created,
                "severity": record.levelname,
                "body": record.getMessage(),
                "attributes": {
                    "logger.name": record.name,
                    "code.function": record.funcName,
                    "code.filepath": record.pathname,
                    "code.lineno": record.lineno,
                },
                "trace_id": format(ctx.trace_id, '032x') if ctx and ctx.is_valid else None,
                "span_id": format(ctx.span_id, '016x') if ctx and ctx.is_valid else None,
            }
            os.write(self.fd, (json.dumps(event) + "\n").encode())
        except Exception:
            pass  # 遥测不应影响 skill 执行
```

### 7.5 Agent 父进程侧处理

```python
# Agent 侧：读取 fd=4 的遥测数据，转发到 SigNoz
async def drain_telemetry_and_forward(fd: int, skill_meta: SkillMeta, parent_span):
    """
    从子进程 fd 读取 NDJSON 遥测事件，
    作为当前 Agent span 的 child 重新导出到 SigNoz
    """
    loop = asyncio.get_event_loop()
    reader = os.fdopen(fd, 'r')
    
    for line in reader:
        if not line.strip():
            continue
        try:
            event = json.loads(line)
            if event["type"] == "log":
                # 作为 Agent 日志发出（带 skill 标签）
                agent_logger.info(
                    event["body"],
                    extra={
                        "skill.key": skill_meta.key,
                        "skill.version": skill_meta.version,
                        "skill.trace_id": event.get("trace_id"),
                        "severity_from_skill": event["severity"],
                    }
                )
            elif event["type"] == "span":
                # 转换为 Agent 的 child span 发到 SigNoz
                forward_span_to_otel(event, skill_meta)
        except json.JSONDecodeError:
            continue
    reader.close()
```

### 7.6 stdout/stderr 兜底

Skill 作者如果不用 logging，直接 `print()`：
- stdout 内容被 Agent 采集，打上 `source=stdout_raw` 标签
- stderr 内容被 Agent 采集，打上 `source=stderr` + `severity=ERROR`
- 都会关联到当前 trace_id（因为 trace_id 在父进程确定）

```python
# Agent 侧处理 stdout/stderr
if stdout:
    agent_logger.info(stdout.decode()[:5000], extra={
        "skill.key": skill_meta.key,
        "skill.version": skill_meta.version,
        "source": "stdout_raw",
    })
if stderr:
    agent_logger.error(stderr.decode()[:5000], extra={
        "skill.key": skill_meta.key,
        "skill.version": skill_meta.version,
        "source": "stderr",
    })
```

### 7.7 SigNoz 中的 Trace 结构

```
[Agent] handle_query (trace_id=abc123)
  ├── [Agent] rule_engine.match
  ├── [Agent] retriever.retrieve  
  ├── [Agent] llm_router.decide
  └── [Agent] skill.execute (skill_key=weather, version=3)
        ├── [Skill] skill.execute (从 TRACEPARENT 继承，同一 trace)
        │     ├── [Skill/auto] requests.get api.weather.com
        │     └── [Skill/manual] parse_response
        └── [Agent] skill.resource_usage (cpu_ms, memory_peak)
```

所有 span 在 SigNoz 中共享同一个 `trace_id`，形成完整链路。

---


## 8. 向量召回与路由机制

### 8.1 整体路由流程

```
用户 Query
    │
    ▼
┌───────────────┐   命中 block/route
│ 规则引擎(前置) │ ──────────────────────────→ 直接返回/路由到指定 skill
└───────────────┘
    │ pass
    ▼
┌───────────────┐
│ 多路向量召回   │  → Top-K 候选 skills
└───────────────┘
    │
    ▼
┌───────────────┐
│ LLM 决策      │  → 选择 skill + 生成参数（Structured Output）
└───────────────┘
    │
    ▼
┌───────────────┐
│ 实验分桶      │  → 确定该用户应使用的 skill 版本
└───────────────┘
    │
    ▼
┌───────────────┐
│ 沙箱执行      │  → 返回结果
└───────────────┘
```

### 8.2 多路召回融合

```python
import numpy as np
from typing import Optional

class MultiRouteRetriever:
    """
    两路独立检索 + RRF 融合：
    - 路径 1：当前 query 的 embedding 直接召回
    - 路径 2：query + 对话历史融合 embedding 召回
    """
    def __init__(self, embedder, vector_store, top_k: int = 15):
        self.embedder = embedder
        self.vector_store = vector_store
        self.top_k = top_k

    async def retrieve(self, query: str, history: list[dict]) -> list:
        # 路径 1：当前 query
        query_vec = await self.embedder.embed(query)
        results_q = self.vector_store.search(query_vec, top_k=self.top_k)

        # 路径 2：带历史上下文（仅在有历史时启用）
        results_c = []
        if history:
            context_text = self._build_context(query, history)
            context_vec = await self.embedder.embed(context_text)
            results_c = self.vector_store.search(context_vec, top_k=self.top_k)

        # RRF 融合
        return self._reciprocal_rank_fusion([results_q, results_c])

    def _build_context(self, query: str, history: list[dict]) -> str:
        """拼接最近 3 轮用户发言 + 当前 query"""
        recent_user = [
            m["content"] for m in history[-6:]
            if m["role"] == "user"
        ][-3:]
        return " ".join(recent_user) + " " + query

    def _reciprocal_rank_fusion(self, result_lists: list, k: int = 60) -> list:
        """RRF 融合排序，k=60 为标准默认值"""
        scores: dict[str, float] = {}
        id_to_item: dict[str, any] = {}

        for results in result_lists:
            if not results:
                continue
            for rank, item in enumerate(results):
                scores[item.id] = scores.get(item.id, 0) + 1.0 / (k + rank + 1)
                id_to_item[item.id] = item

        sorted_ids = sorted(scores, key=scores.get, reverse=True)
        return [id_to_item[i] for i in sorted_ids[:self.top_k]]
```

### 8.3 向量索引管理

```python
import faiss
import numpy as np
import threading

class SkillVectorIndex:
    """
    进程内 FAISS 索引，支持：
    - 启动时从持久化文件加载（避免每次重算）
    - 增量添加（新 skill 发布时）
    - 双缓冲原子切换（全量重建时）
    """
    def __init__(self, dim: int = 1536):
        self.dim = dim
        self.index = faiss.IndexFlatIP(dim)  # 内积（cosine sim 需归一化）
        self.id_map: list[str] = []           # position → skill_id
        self._lock = threading.RLock()
        self._rebuilding = False

    def add(self, skill_id: str, embedding: np.ndarray):
        """增量添加（新 skill 发布时调用）"""
        vec = embedding.reshape(1, -1).astype('float32')
        vec /= np.linalg.norm(vec)  # 归一化
        with self._lock:
            self.index.add(vec)
            self.id_map.append(skill_id)

    def search(self, query_vec: np.ndarray, top_k: int = 15) -> list:
        vec = query_vec.reshape(1, -1).astype('float32')
        vec /= np.linalg.norm(vec)
        with self._lock:
            scores, indices = self.index.search(vec, top_k)
        
        results = []
        for score, idx in zip(scores[0], indices[0]):
            if idx < 0 or idx >= len(self.id_map):
                continue
            results.append(SearchResult(
                id=self.id_map[idx],
                score=float(score)
            ))
        return results

    def rebuild_atomic(self, all_skills: list[tuple[str, np.ndarray]]):
        """全量重建（双缓冲 + 原子切换）"""
        new_index = faiss.IndexFlatIP(self.dim)
        new_id_map = []
        
        for skill_id, embedding in all_skills:
            vec = embedding.reshape(1, -1).astype('float32')
            vec /= np.linalg.norm(vec)
            new_index.add(vec)
            new_id_map.append(skill_id)
        
        # 原子切换
        with self._lock:
            self.index = new_index
            self.id_map = new_id_map

    def save(self, path: str):
        """持久化到磁盘（重启时快速恢复）"""
        faiss.write_index(self.index, f"{path}.faiss")
        with open(f"{path}.ids", 'w') as f:
            json.dump(self.id_map, f)

    def load(self, path: str):
        """从磁盘加载"""
        if os.path.exists(f"{path}.faiss"):
            self.index = faiss.read_index(f"{path}.faiss")
            with open(f"{path}.ids", 'r') as f:
                self.id_map = json.load(f)
```

### 8.4 LLM 路由决策（Structured Output）

```python
from pydantic import BaseModel, Field
from typing import Optional

class SkillSelection(BaseModel):
    """LLM 输出的结构化 skill 选择"""
    skill_key: Optional[str] = Field(None, description="选中的 skill key，null 表示不需要 skill")
    parameters: Optional[dict] = Field(None, description="传给 skill 的参数")
    reasoning: str = Field(description="选择理由")

class LLMRouter:
    def __init__(self, llm_client):
        self.llm = llm_client

    async def decide(self, candidates: list[SkillMeta], query: str, 
                     history: list[dict]) -> SkillSelection:
        # 构建 prompt（只包含候选 skill 的描述和参数 schema）
        skill_descriptions = self._format_candidates(candidates)
        
        # 使用 structured output（function calling / JSON schema）
        response = await self.llm.chat(
            messages=[
                {"role": "system", "content": ROUTER_SYSTEM_PROMPT},
                *history[-4:],
                {"role": "user", "content": query},
            ],
            tools=skill_descriptions,
            response_format=SkillSelection,
        )
        
        selection = SkillSelection.model_validate(response)
        
        # === 安全校验 ===
        if selection.skill_key:
            # 1. 必须在候选列表中
            valid_keys = {s.key for s in candidates}
            if selection.skill_key not in valid_keys:
                return SkillSelection(skill_key=None, parameters=None, 
                                      reasoning="LLM selected invalid skill, falling back to chat")
            
            # 2. 参数必须符合 schema
            target_skill = next(s for s in candidates if s.key == selection.skill_key)
            if not self._validate_params(selection.parameters, target_skill.parameters):
                return SkillSelection(skill_key=None, parameters=None,
                                      reasoning="Parameters validation failed")
        
        return selection

    def _validate_params(self, params: dict, schema: dict) -> bool:
        """用 JSON Schema 校验参数"""
        try:
            import jsonschema
            jsonschema.validate(params, schema)
            return True
        except jsonschema.ValidationError:
            return False
```

### 8.5 Prompt Injection 防护

```python
class SafetyGuard:
    """敏感 skill 的二次确认机制"""
    
    SENSITIVE_SKILLS = {"send_email", "call_api", "modify_data", "transfer"}
    
    def check(self, selection: SkillSelection, user_id: str) -> tuple[bool, str]:
        if selection.skill_key not in self.SENSITIVE_SKILLS:
            return True, ""
        
        # 敏感 skill 需要额外检查
        # 1. 用户是否在白名单
        if not self._user_authorized(user_id, selection.skill_key):
            return False, "User not authorized for this skill"
        
        # 2. 参数是否异常（如收件人不在允许范围内）
        if not self._params_safe(selection):
            return False, "Parameters contain suspicious content"
        
        return True, ""
```

### 8.6 分层路由策略

| Skills 数量 | 推荐方案 |
|-------------|---------|
| < 30 | 全量 skill 描述传给 LLM，无需向量召回 |
| 30 ~ 200 | 标签/分类预过滤 + LLM |
| 200 ~ 5000 | 向量召回 Top-K + LLM |
| > 5000 | 分层分类 + 向量召回 + LLM |

---

## 9. 规则引擎

### 9.1 设计定位

- 规则在 Skills 管理平台中配置和管理
- Agent 服务通过**共享 DB 只读视图 + 缓存**读取规则
- 和 skills 使用相同的配置加载机制（config_version 轮询 + SQS 加速）

### 9.2 Agent 侧规则引擎实现

```python
import re
import ahocorasick
from dataclasses import dataclass
from typing import Optional

@dataclass
class RuleMatch:
    action: str              # block | route | pass
    skill_key: Optional[str] = None
    response: Optional[str] = None
    rule_id: Optional[int] = None

class RuleEngine:
    """
    高性能规则引擎：
    - 敏感词：Aho-Corasick 自动机（O(n+m)，n=文本长度，m=匹配数）
    - 关键词：Aho-Corasick 自动机
    - 正则：使用 google/re2 防 ReDoS，带超时保护
    """
    def __init__(self):
        self._ac_sensitive: ahocorasick.Automaton = ahocorasick.Automaton()
        self._ac_keywords: ahocorasick.Automaton = ahocorasick.Automaton()
        self._regex_rules: list[tuple[re.Pattern, dict]] = []
        self._loaded_version: int = 0

    def load_rules(self, rules: list[dict]):
        """从 DB 视图加载规则，重建自动机"""
        ac_sensitive = ahocorasick.Automaton()
        ac_keywords = ahocorasick.Automaton()
        regex_rules = []

        for rule in sorted(rules, key=lambda r: r["priority"]):
            if rule["rule_type"] == "sensitive_block":
                ac_sensitive.add_word(rule["pattern"], rule)
            elif rule["rule_type"] == "keyword_trigger":
                ac_keywords.add_word(rule["pattern"], rule)
            elif rule["rule_type"] == "regex_trigger":
                try:
                    # 使用 re2 如果可用，否则 re + 超时
                    pattern = re.compile(rule["pattern"], re.IGNORECASE)
                    regex_rules.append((pattern, rule))
                except re.error:
                    continue  # 跳过无效正则

        ac_sensitive.make_automaton()
        ac_keywords.make_automaton()

        # 原子切换
        self._ac_sensitive = ac_sensitive
        self._ac_keywords = ac_keywords
        self._regex_rules = regex_rules

    def match(self, query: str) -> RuleMatch:
        """执行规则匹配，按优先级返回第一个命中"""
        
        # 1. 敏感词拦截（最高优先级）
        for _, rule in self._ac_sensitive.iter(query):
            return RuleMatch(
                action="block",
                response=rule.get("response_template", "输入包含敏感内容，无法处理"),
                rule_id=rule["id"]
            )

        # 2. 关键词路由
        for _, rule in self._ac_keywords.iter(query):
            return RuleMatch(
                action="route",
                skill_key=rule["target_skill_key"],
                rule_id=rule["id"]
            )

        # 3. 正则路由
        for pattern, rule in self._regex_rules:
            try:
                if pattern.search(query):
                    return RuleMatch(
                        action="route",
                        skill_key=rule["target_skill_key"],
                        rule_id=rule["id"]
                    )
            except Exception:
                continue  # 正则执行异常不影响流程

        return RuleMatch(action="pass")
```

### 9.3 规则缓存策略

```python
class RulesCache:
    """
    和 skills/experiments 使用相同的 config_version 机制：
    - 每 30s 查一次 config_version
    - 变化时才全量拉取规则
    - SQS 通知时立即查一次
    """
    def __init__(self, db, rule_engine: RuleEngine, ttl: int = 30):
        self.db = db
        self.engine = rule_engine
        self.ttl = ttl
        self._last_check = 0
        self._known_version = 0

    async def ensure_fresh(self):
        now = time.time()
        if now - self._last_check < self.ttl:
            return
        self._last_check = now

        latest = await self.db.fetch_val("SELECT MAX(version) FROM config_versions")
        if latest == self._known_version:
            return  # 没变化，跳过

        # 全量拉取
        rules = await self.db.fetch_all(
            "SELECT * FROM v_agent_rules ORDER BY priority"
        )
        self.engine.load_rules(rules)
        self._known_version = latest

    def on_sqs_notification(self):
        """SQS 收到通知时强制刷新"""
        self._last_check = 0  # 重置 TTL，下次 ensure_fresh 时会查
```

### 9.4 规则与实验的优先级关系

**明确约定**：规则引擎只决定 `skill_key`，**不决定版本**。版本选择永远由实验分桶决定。

```
规则命中 → skill_key=search_web → 实验分桶 → version=3 or version=4
```

即使规则 hard route 到某个 skill，如果该 skill 正在做 A/B 实验，流量仍会被分桶。

---

## 10. 版本管理与 A/B 实验

### 10.1 版本状态流转

```
                  上传成功
     ┌─────────────────────────┐
     │                         ▼
[uploading] ──超时/失败──→ [deleted]
                         
[draft] ──提交审批──→ [testing] ──审批通过/canary通过──→ [published]
                         │                                  │
                         │ 审批拒绝                          │ 新版本发布/手动下线
                         ▼                                  ▼
                      [draft]                          [deprecated]
```

### 10.2 实验分桶机制

**核心原则**：使用 bucket range 分配（而非 threshold），扩量时只分配未使用的 bucket，已分配的 bucket 不重新分配。

```python
import hashlib

class ExperimentRouter:
    def __init__(self):
        self.experiments: dict[str, dict] = {}  # skill_key -> experiment config

    def get_version(self, skill_key: str, user_id: str, 
                    default_version: int) -> tuple[int, Optional[str]]:
        """
        返回 (version, variant_id)
        如果没有实验，返回 (default_version, None)
        """
        exp = self.experiments.get(skill_key)
        if not exp or exp["status"] != "active":
            return default_version, None

        # 基于 user_id + experiment_name 的一致性哈希分桶
        bucket = self._hash_to_bucket(exp["experiment_name"], user_id)
        
        # 查找 bucket 落在哪个 variant
        for variant in exp["variants"]:
            if self._in_ranges(bucket, variant["bucket_ranges"]):
                return variant["skill_version"], variant["variant_id"]
        
        # 未分配的 bucket（holdout 或未覆盖）→ 走默认版本
        return default_version, "unassigned"

    def _hash_to_bucket(self, experiment_name: str, user_id: str) -> int:
        """一致性哈希，保证同一用户始终落在同一 bucket"""
        key = f"{experiment_name}:{user_id}"
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % 100

    def _in_ranges(self, bucket: int, ranges: list[list[int]]) -> bool:
        """检查 bucket 是否在范围内（左闭右开）"""
        for r in ranges:
            if r[0] <= bucket < r[1]:
                return True
        return False
```

### 10.3 实验配置示例

```json
{
  "experiment_name": "weather_prompt_optimization",
  "skill_key": "weather_query",
  "experiment_type": "a_b_test",
  "status": "active",
  "variants": [
    {
      "variant_id": "control",
      "skill_version": 2,
      "bucket_ranges": [[0, 50]],
      "is_holdout": false
    },
    {
      "variant_id": "treatment_a",
      "skill_version": 3,
      "bucket_ranges": [[50, 80]],
      "is_holdout": false
    },
    {
      "variant_id": "treatment_b",
      "skill_version": 4,
      "bucket_ranges": [[80, 95]],
      "is_holdout": false
    },
    {
      "variant_id": "holdout",
      "skill_version": 2,
      "bucket_ranges": [[95, 100]],
      "is_holdout": true
    }
  ],
  "guardrail_config": {
    "max_error_rate_ratio": 2.0,
    "max_p95_latency_ratio": 1.5,
    "min_sample_size": 100
  }
}
```

**扩量规则**：只能从 "unassigned" 的 bucket 中分配，不能重新分配已有 variant 的 bucket。例如 treatment_a 要从 30% 扩到 50%，只能把 `[[50,80]]` 改成 `[[50,95]]`（前提是 treatment_b 已停止释放了 [80,95]）。

### 10.4 Canary 发布流程

```
Phase 1: Canary（验证"不崩"）
  - 1% 流量（bucket [99, 100)）
  - 观察 1 小时
  - 看错误率、P95 延迟
  - 通过 → 扩到 10%
  - 失败 → 自动停止

Phase 2: A/B Test（验证"更好"）
  - 50% 流量
  - 运行 3-7 天
  - 看业务指标（成功率、用户满意度）
  - 通过 → 全量发布（100%）
  - 失败 → 回滚
```

### 10.5 Guardrail 自动熔断

**决策逻辑在 Agent 侧**（因为 Agent 有实时 metrics 数据），**停止信号回写管理平台**。

```python
class ExperimentGuardrail:
    """Agent 侧定期检查实验健康度"""
    
    def __init__(self, metrics_client, db_client, check_interval: int = 60):
        self.metrics = metrics_client    # 查 SigNoz / 本地 metrics
        self.db = db_client
        self.check_interval = check_interval

    async def check_all_experiments(self):
        for skill_key, exp in self.experiments.items():
            if not exp.get("guardrail_config"):
                continue
            
            config = exp["guardrail_config"]
            control = self._get_variant_metrics(exp, "control")
            
            for variant in exp["variants"]:
                if variant["is_holdout"] or variant["variant_id"] == "control":
                    continue
                
                treatment = self._get_variant_metrics(exp, variant["variant_id"])
                
                # 样本量不够，跳过
                if treatment.sample_size < config.get("min_sample_size", 100):
                    continue
                
                # 错误率检查
                if control.error_rate > 0:
                    ratio = treatment.error_rate / control.error_rate
                    if ratio > config["max_error_rate_ratio"]:
                        await self._auto_stop(exp, f"Error rate ratio {ratio:.2f} exceeds threshold")
                        break
                
                # 延迟检查
                if control.p95_latency > 0:
                    ratio = treatment.p95_latency / control.p95_latency
                    if ratio > config["max_p95_latency_ratio"]:
                        await self._auto_stop(exp, f"P95 latency ratio {ratio:.2f} exceeds threshold")
                        break

    async def _auto_stop(self, exp: dict, reason: str):
        """回写停止信号到管理平台 DB"""
        await self.db.execute(
            "UPDATE skill_experiments SET status='auto_stopped', "
            "auto_stopped_at=NOW(), auto_stop_reason=%s WHERE id=%s",
            (reason, exp["id"])
        )
        # 同时更新本地缓存
        exp["status"] = "auto_stopped"
```

### 10.6 实验结果分析

**分析能力由 SigNoz 承担**，管理平台提供便捷链接：
- 平台页面展示实验基本信息和当前状态
- "查看详情"按钮跳转到 SigNoz Dashboard（预配 dashboard，按 `skill.key` + `experiment.variant_id` 分组）
- 关键指标：成功率、平均延迟、P95 延迟、用户满意度评分（如有）

---


## 11. 热加载与配置下发

### 11.1 加载机制概览

```
┌────────────────────────────────────────────────────────┐
│ Agent 实例                                              │
│                                                        │
│  启动                                                   │
│  ├── 拉 config_version snapshot（全量）                  │
│  ├── 加载 rules → 构建 AC 自动机                        │
│  ├── 加载 experiments → 构建分桶表                       │
│  ├── 加载 skills 元数据 → 构建 FAISS 索引               │
│  └── 订阅 SQS 队列                                     │
│                                                        │
│  稳态                                                   │
│  ├── 每 30s 轮询 MAX(config_version)                    │
│  │   └── 变了 → 增量/全量刷新                           │
│  ├── SQS 收到通知 → 立即触发一次轮询                     │
│  └── Skill 首次执行时 → L2/L3 缓存加载                  │
│                                                        │
│  强制刷新                                               │
│  └── 收到 "force_evict" 事件 → 清除指定 skill 的本地缓存 │
└────────────────────────────────────────────────────────┘
```

### 11.2 配置同步实现

```python
import asyncio, time

class ConfigSynchronizer:
    """
    统一的配置同步器，管理 skills/rules/experiments 的加载
    """
    def __init__(self, db, s3, sqs, rule_engine, experiment_router, 
                 vector_index, skill_cache, poll_interval: int = 30):
        self.db = db
        self.s3 = s3
        self.sqs = sqs
        self.rule_engine = rule_engine
        self.experiment_router = experiment_router
        self.vector_index = vector_index
        self.skill_cache = skill_cache
        self.poll_interval = poll_interval
        self._current_version = 0
        self._running = False

    async def start(self):
        """启动同步：全量初始化 + 后台轮询 + SQS 监听"""
        await self._full_sync()
        self._running = True
        asyncio.create_task(self._poll_loop())
        asyncio.create_task(self._sqs_listener())

    async def _full_sync(self):
        """全量同步所有配置"""
        latest_version = await self.db.fetch_val(
            "SELECT MAX(version) FROM config_versions"
        )
        
        # 加载规则
        rules = await self.db.fetch_all("SELECT * FROM v_agent_rules")
        self.rule_engine.load_rules(rules)
        
        # 加载实验
        experiments = await self.db.fetch_all("SELECT * FROM v_agent_experiments")
        self.experiment_router.load_experiments(experiments)
        
        # 加载 skills 元数据（用于向量索引）
        skills = await self.db.fetch_all("SELECT * FROM v_agent_skills")
        await self._rebuild_vector_index(skills)
        
        self._current_version = latest_version

    async def _poll_loop(self):
        """定期轮询 config_version"""
        while self._running:
            await asyncio.sleep(self.poll_interval)
            await self._check_and_sync()

    async def _sqs_listener(self):
        """监听 SQS 通知，收到后立即触发同步"""
        while self._running:
            messages = await self.sqs.receive_messages(wait_time=20)
            if messages:
                await self._check_and_sync()
                for msg in messages:
                    await self.sqs.delete_message(msg)

    async def _check_and_sync(self):
        """检查版本变化，按需同步"""
        latest = await self.db.fetch_val(
            "SELECT MAX(version) FROM config_versions"
        )
        if latest == self._current_version:
            return
        
        # 查看变更类型，增量处理
        changes = await self.db.fetch_all(
            "SELECT * FROM config_versions WHERE version > %s ORDER BY version",
            (self._current_version,)
        )
        
        need_rules_reload = False
        need_experiments_reload = False
        need_skills_reload = False
        force_evict_skills = []
        
        for change in changes:
            if change["change_type"] == "rule":
                need_rules_reload = True
            elif change["change_type"] == "experiment":
                need_experiments_reload = True
            elif change["change_type"] == "skill":
                need_skills_reload = True
                detail = change.get("change_detail", {})
                if detail.get("action") == "deprecate":
                    force_evict_skills.append(detail["skill_key"])
        
        # 按需刷新
        if need_rules_reload:
            rules = await self.db.fetch_all("SELECT * FROM v_agent_rules")
            self.rule_engine.load_rules(rules)
        
        if need_experiments_reload:
            experiments = await self.db.fetch_all("SELECT * FROM v_agent_experiments")
            self.experiment_router.load_experiments(experiments)
        
        if need_skills_reload:
            skills = await self.db.fetch_all("SELECT * FROM v_agent_skills")
            await self._rebuild_vector_index(skills)
        
        # 强制驱逐 deprecated 的 skill 缓存
        for skill_key in force_evict_skills:
            self.skill_cache.invalidate(skill_key)
        
        self._current_version = latest

    async def _rebuild_vector_index(self, skills: list[dict]):
        """重建向量索引"""
        all_embeddings = []
        for skill in skills:
            embedding = await self._get_or_compute_embedding(skill)
            all_embeddings.append((skill["skill_key"], embedding))
        self.vector_index.rebuild_atomic(all_embeddings)
```

### 11.3 多实例一致性保证

**设计目标**：最终一致性（不追求强一致），但提供可观测性。

**Agent 心跳上报**：
```python
# Agent 每 60s 上报一次自身状态
async def report_heartbeat(self):
    await self.db.execute(
        "INSERT INTO agent_heartbeats (instance_id, config_version, reported_at) "
        "VALUES (%s, %s, NOW()) "
        "ON DUPLICATE KEY UPDATE config_version=%s, reported_at=NOW()",
        (self.instance_id, self._current_version, self._current_version)
    )
```

**管理平台侧**：提供"集群配置分布"页面
```sql
SELECT config_version, COUNT(*) as instance_count, 
       MAX(reported_at) as latest_report
FROM agent_heartbeats
WHERE reported_at > NOW() - INTERVAL 5 MINUTE
GROUP BY config_version;
```

如果存在实例落后超过 5 分钟，平台发出告警。

### 11.4 降级策略

| 故障场景 | 降级行为 |
|---------|---------|
| RDS 不可达 | 使用本地已缓存的 config，继续服务 |
| S3 不可达 | L2 磁盘缓存兜底（skill 最近 3 个版本都在本地） |
| SQS 不可达 | 退化为纯轮询模式（30s 延迟） |
| SQS + RDS 都不可达 | 完全使用本地缓存，告警通知运维 |
| 新版本 skill 下载失败 | 继续使用上一个可用版本 |

---

## 12. 调试场景设计

### 12.1 调试与生产的对比

| 维度 | 调试场景 | 生产场景 |
|------|---------|---------|
| 触发方式 | 管理平台"调试"按钮 | 用户真实请求 |
| Skill 状态 | 可使用 `testing` / `draft` 版本 | 仅 `published` |
| 流量标记 | `skill.debug_mode=true` | `skill.debug_mode=false` |
| 缓存 | 不复用生产缓存（调试频繁改动） | 使用三级缓存 |
| Metric | 不进入生产 metric | 正常统计 |
| Trace | 100% 采样 + `debug=true` 标签 | 按采样率 |
| Mock | 支持 Mock 外部 API | 真实调用 |
| 限速 | 10 req/min/developer | 生产限速策略 |
| user_id | `debug-user-{developer_id}` | 真实用户 ID |

### 12.2 调试接口设计

```python
# 管理平台提供的调试 API
@app.post("/api/v1/skills/{skill_key}/debug")
async def debug_skill(
    skill_key: str,
    body: DebugRequest,
    current_user: User = Depends(get_current_user)
):
    """
    调试 API 直接调用 Agent 的执行引擎，但带 debug 标记
    """
    # 限速检查
    await rate_limiter.check(current_user.id, limit=10, window=60)
    
    # 加载指定版本（可以是 draft/testing）
    skill = await load_skill_any_status(skill_key, body.version)
    
    # 调用 Agent 执行引擎
    result = await executor.execute(
        skill=skill,
        params=body.params,
        user_id=f"debug-user-{current_user.id}",
        debug_mode=True,
        mock_mode=body.mock_mode,
    )
    
    # 返回结果 + trace_id（方便在 SigNoz 中查看详细链路）
    return {
        "result": result,
        "trace_id": get_current_trace_id(),
        "execution_time_ms": elapsed,
        "signoz_url": f"https://signoz.internal/trace/{get_current_trace_id()}"
    }
```

### 12.3 Mock 协议

当 `SKILL_MOCK_MODE=1` 时：
- Runtime bootstrap 在 auto-instrumentation 阶段额外注入 Mock 拦截器
- 所有出站 HTTP 请求被拦截，匹配预设的 mock 规则
- 未匹配的请求返回 `503 Mock Not Configured`

```python
# runtime 内的 mock 拦截器
class MockInterceptor:
    def __init__(self, mock_rules: dict):
        self.rules = mock_rules  # {"https://api.weather.com/*": {"status": 200, "body": {...}}}
    
    def intercept(self, request):
        for pattern, response in self.rules.items():
            if fnmatch(request.url, pattern):
                return MockResponse(
                    status_code=response["status"],
                    json=response.get("body")
                )
        return MockResponse(status_code=503, text="Mock not configured for this endpoint")
```

### 12.4 调试用例沉淀（Phase 3）

```sql
CREATE TABLE skill_test_cases (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    skill_key VARCHAR(128) NOT NULL,
    case_name VARCHAR(256),
    input_params JSON NOT NULL,
    expected_output_pattern JSON,      -- 可以是精确匹配或正则
    is_regression BOOLEAN DEFAULT false,
    created_by VARCHAR(128),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_skill_regression (skill_key, is_regression)
);
```

发布前自动回归：
- 状态从 `testing` → `published` 时，系统自动运行该 skill 的所有 `is_regression=true` 的 case
- 全部通过才允许发布
- 有失败则阻断，需人工确认

---

## 13. 扩展性与性能优化

### 13.1 Embedding 缓存

```python
from functools import lru_cache
import hashlib

class CachedEmbedder:
    """Embedding 结果缓存，避免重复计算"""
    
    def __init__(self, base_embedder, cache_size: int = 10000):
        self.base = base_embedder
        self._cache = {}  # text_hash -> embedding
        self.cache_size = cache_size
        self.hits = 0
        self.misses = 0

    async def embed(self, text: str) -> np.ndarray:
        key = hashlib.md5(text.encode()).hexdigest()
        if key in self._cache:
            self.hits += 1
            return self._cache[key]
        
        self.misses += 1
        result = await self.base.embed(text)
        
        if len(self._cache) >= self.cache_size:
            # 简单 LRU：删除最早的 10%
            keys_to_remove = list(self._cache.keys())[:self.cache_size // 10]
            for k in keys_to_remove:
                del self._cache[k]
        
        self._cache[key] = result
        return result
```

### 13.2 并行化处理

```python
async def handle_query(query: str, history: list, user_id: str) -> str:
    """
    主请求处理流程，规则和召回并行执行
    """
    # 并行：规则匹配 + 向量召回（两者无依赖）
    rule_task = asyncio.create_task(rule_engine_match(query))
    retrieval_task = asyncio.create_task(retriever.retrieve(query, history))

    # 等规则结果（通常 < 1ms）
    match = await rule_task
    
    if match.action == "block":
        retrieval_task.cancel()
        return match.response
    
    if match.action == "route":
        retrieval_task.cancel()
        # 规则路由 → 仍走实验分桶决定版本
        version, variant = experiment_router.get_version(
            match.skill_key, user_id, get_latest_version(match.skill_key)
        )
        skill = await load_skill(match.skill_key, version)
        # 需要 LLM 生成参数
        params = await llm_router.extract_params(skill, query, history)
        return await execute_with_trace(skill, params, user_id, variant)

    # 规则未命中 → 等召回结果
    candidates = await retrieval_task
    
    # LLM 决策
    selection = await llm_router.decide(candidates, query, history)
    
    if not selection.skill_key:
        return await llm_router.chat_directly(query, history)
    
    # 实验分桶
    version, variant = experiment_router.get_version(
        selection.skill_key, user_id, get_latest_version(selection.skill_key)
    )
    
    # 安全检查
    safe, reason = safety_guard.check(selection, user_id)
    if not safe:
        return f"无法执行该操作：{reason}"
    
    # 执行
    skill = await load_skill(selection.skill_key, version)
    return await execute_with_trace(skill, selection.parameters, user_id, variant)
```

### 13.3 语义缓存（Phase 3）

```python
class SemanticCache:
    """
    相似 query 的结果缓存：
    - "查北京天气" 和 "北京天气咋样" 命中同一缓存
    - 通过 embedding 相似度判断（> 0.95 认为相同）
    """
    def __init__(self, embedder, threshold: float = 0.95, ttl: int = 300):
        self.embedder = embedder
        self.threshold = threshold
        self.ttl = ttl
        self._cache: list[tuple[np.ndarray, str, float]] = []  # (vec, result, timestamp)

    async def get(self, query: str) -> Optional[str]:
        vec = await self.embedder.embed(query)
        now = time.time()
        
        for cached_vec, result, ts in self._cache:
            if now - ts > self.ttl:
                continue
            similarity = np.dot(vec, cached_vec)
            if similarity > self.threshold:
                return result
        return None
```

### 13.4 性能基准目标

| 指标 | 目标 |
|------|------|
| 规则引擎匹配 | < 1ms（AC 自动机） |
| 向量召回 | < 10ms（FAISS，< 10K skills） |
| 三级缓存 L1 命中 | < 0.1ms |
| 三级缓存 L2 命中 | < 5ms |
| Skill 执行（script） | < 30s（timeout） |
| 端到端（无 LLM） | < 50ms |
| 端到端（含 LLM） | < 3s |

---

## 14. 监控、告警与降级

### 14.1 关键 Metrics（SigNoz 中）

```yaml
# 业务指标
skill_request_total:
  labels: [skill_key, skill_version, variant_id, status, debug_mode]
  type: counter

skill_request_duration_seconds:
  labels: [skill_key, skill_version, variant_id]
  type: histogram
  buckets: [0.01, 0.05, 0.1, 0.5, 1, 3, 10, 30]

skill_selection_total:
  labels: [skill_key, selection_source]  # source: rule/vector/llm/none
  type: counter

# 技术指标
skill_cache_hit_total:
  labels: [level]  # L1, L2, L3
  type: counter

skill_load_failed_total:
  labels: [skill_key, reason]  # s3_error, checksum_mismatch, timeout
  type: counter

config_sync_version:
  labels: [instance_id]
  type: gauge

rule_engine_match_duration_seconds:
  type: histogram

vector_retrieval_duration_seconds:
  type: histogram

llm_router_duration_seconds:
  type: histogram
```

### 14.2 SigNoz Trace Attributes 规范

```yaml
# Agent 侧强制注入（所有 skill 相关 span）
skill.key: string
skill.version: int
skill.config_version: int
skill.variant_id: string | null
skill.experiment_name: string | null
skill.debug_mode: bool
skill.mock_mode: bool
skill.cache_hit_level: "L1" | "L2" | "L3" | "miss"
skill.execution_time_ms: float
skill.sandbox_type: "bwrap" | "gvisor" | "firecracker"
skill.exit_code: int

# Skill 内部 span 自动前缀
skill.internal.{user_span_name}

# 资源使用（Agent 沙箱外测量）
skill.resource.cpu_ms: float
skill.resource.memory_peak_bytes: int
skill.resource.stdout_bytes: int
```

### 14.3 告警规则

| 告警 | 条件 | 级别 |
|------|------|------|
| Skill 执行失败率高 | `rate(skill_request_total{status="error"}) / rate(skill_request_total) > 0.05` 持续 5 分钟 | P1 |
| 端到端延迟高 | `histogram_quantile(0.95, skill_request_duration_seconds) > 3` 持续 5 分钟 | P2 |
| S3 下载失败 | `rate(skill_load_failed_total{reason="s3_error"}) > 0` 持续 2 分钟 | P1 |
| 缓存命中率低 | `skill_cache_hit_total{level="L1"} / sum(skill_cache_hit_total) < 0.8` 持续 10 分钟 | P3 |
| Config 版本落后 | Agent 实例 config_version 落后最新版 > 5 分钟 | P2 |
| 实验自动熔断 | `skill_experiments.status = 'auto_stopped'` | P2（通知实验负责人） |

### 14.4 降级策略汇总

| 组件故障 | 影响 | 降级方案 |
|---------|------|---------|
| RDS 不可达 | 无法获取最新配置 | 用本地缓存继续服务，告警 |
| S3 不可达 | 新 skill 无法加载 | L2 磁盘缓存兜底（最近 3 版本） |
| SQS 不可达 | 配置更新延迟 | 退化为 30s 轮询 |
| FAISS 索引损坏 | 向量召回失败 | 回退到关键词匹配 / 全量传 LLM |
| LLM 服务异常 | 无法做 skill 选择 | 使用规则引擎直接路由 + 预设回复 |
| Embedding 服务异常 | 向量召回失败 | 使用缓存的 embedding + 关键词匹配 |
| Skill 执行超时 | 单次请求失败 | 返回友好提示 + 记录失败 |

---

## 15. 实施路线

### Phase 1：MVP（2-3 周）

**目标**：跑通核心链路，markdown 类型 skill 先上线

- [ ] RDS 表结构创建（skills, config_versions, audit_log）
- [ ] S3 存储结构 + 上传/下载工具
- [ ] 管理平台 Web 后台：Skill CRUD + 发布状态流转
- [ ] Agent 配置同步器（轮询 config_version）
- [ ] markdown 类型 skill 的加载和返回
- [ ] 三级缓存（L1 内存 + L2 磁盘 + L3 S3）
- [ ] 版本号并发安全（sequence 表）
- [ ] 发布一致性状态机（uploading → draft → published）

### Phase 2：脚本执行 + 安全（3-4 周）

**目标**：script 类型 skill 可安全执行

- [ ] bubblewrap 沙箱集成
- [ ] 多 FD 通道（fd=3 结果，fd=4 遥测）
- [ ] Runtime bootstrap（logging handler + OTel auto-instrumentation）
- [ ] SigNoz trace 接入（TRACEPARENT 透传 + FD bridge）
- [ ] 基础依赖集定义 + 白名单管控
- [ ] 调试 API（mock 协议、debug 标记）
- [ ] 环境变量白名单 + 资源限制

### Phase 3：智能路由 + 实验（3-4 周）

**目标**：向量召回 + A/B 测试上线

- [ ] FAISS 向量索引（双缓冲 + 持久化）
- [ ] 多路召回 + RRF 融合
- [ ] LLM Structured Output 路由 + 参数校验
- [ ] Prompt injection 防护（敏感 skill 白名单）
- [ ] 规则引擎（AC 自动机 + re2）
- [ ] 实验配置表 + Bucket Range 分桶
- [ ] Canary 发布流程
- [ ] SQS 事件加速通知

### Phase 4：生产化（2-3 周）

**目标**：可上生产的完整系统

- [ ] Guardrail 自动熔断
- [ ] Agent 心跳上报 + 集群版本分布页
- [ ] 管理平台权限模型（Owner/Reviewer/Publisher）
- [ ] 审批工作流
- [ ] 审计日志完善
- [ ] SigNoz Dashboard 模板（预配）
- [ ] 告警规则配置
- [ ] 降级预案演练
- [ ] 性能压测 + 基准验证

### Phase 5：增强（持续）

- [ ] 调试用例沉淀为回归测试
- [ ] 语义缓存
- [ ] 升级到 gVisor（如果 bwrap 安全性不够）
- [ ] 支持 skill 间调用协议
- [ ] 实验报告页面（集成 SigNoz 查询）
- [ ] Embedding 模型版本管理

---

## 16. 附录：已知风险与决策记录

### 16.1 设计决策记录（ADR）

| # | 决策 | 理由 | 备选方案 |
|---|------|------|---------|
| ADR-001 | 不自研 Skill SDK，使用标准 logging + OTel API | 降低作者学习成本，避免版本锁定 | 自研 SDK |
| ADR-002 | 遥测走 FD bridge，不走网络 | 沙箱可禁止出站，统一管控 | 子进程直连 SigNoz |
| ADR-003 | 规则和 skills 共享 DB + 相同缓存机制 | 简化架构，统一生效延迟 | 规则走独立缓存/Redis |
| ADR-004 | SQS 只做通知信号，不携带 payload | SQS 挂了不影响正确性 | SQS 携带完整配置 |
| ADR-005 | Bucket range 分配，不用 threshold | 扩量不打破 sticky bucketing | md5 % 100 < threshold |
| ADR-006 | Agent 直连 DB（只读视图） | 起步简单，低延迟 | 管理平台提供 HTTP API |
| ADR-007 | Guardrail 决策在 Agent 侧 | Agent 有实时 metrics | 管理平台定期查 SigNoz |
| ADR-008 | 基础依赖白名单制 | 避免冷启动、依赖冲突 | 每个 skill 独立 venv |

### 16.2 已知风险

| 风险 | 影响 | 缓解措施 |
|------|------|---------|
| Embedding 模型升级需全量重算 | 切换期间召回质量下降 | 灰度切换 + 双模型并行期 |
| 正则 ReDoS | 规则引擎阻塞 | 使用 re2 或正则执行超时 |
| Skill 代码窃取 Agent 凭证 | 安全事件 | 环境变量白名单 + 沙箱 |
| 多实例 config 短暂不一致 | A/B 数据轻微污染 | 可接受，心跳监控 |
| LLM 幻觉选择不存在的 skill | 请求失败 | 候选列表校验 + fallback to chat |
| S3 大面积故障 | 新 skill 无法加载 | L2 磁盘缓存兜底 3 个版本 |

### 16.3 Skill 开发者约定（对外文档）

```
=== Skill 开发规范 ===

1. 入口：必须提供 main(params: dict) -> dict 函数
2. 日志：使用 logging 标准库（禁止 logging.basicConfig）
3. Tracing：可选使用 opentelemetry.trace.get_tracer(__name__)
4. 返回值：必须是 JSON 可序列化的 dict
5. 依赖：仅限平台基础依赖集（见 base_requirements.txt），超出需审批
6. 禁止：读写 /etc、/proc，fork 子进程，监听端口
7. 超时：默认 30 秒，超时将被 kill
8. 网络：默认禁止出站，需要时在 skill.yaml 声明白名单域名
9. 本地开发：直接 python run.py 可运行（无平台依赖）
```

---

> **文档结束**  
> 本方案汇总了多轮评审的所有讨论成果，覆盖了架构设计、安全沙箱、可观测性接入、向量召回、实验系统、热加载等核心维度。待人工评审确认后进入实施阶段。
