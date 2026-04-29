# 多Agent协同运营自动化系统

一个基于Python的多Agent协同运营自动化系统，支持任务调度、工作流编排、Agent管理等核心功能。

## 系统架构

```
┌─────────────────────────────────────────────────────────────┐
│                      Web API Layer                          │
│                    (FastAPI + Uvicorn)                      │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                    Core System Layer                        │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐ │
│  │ Agent       │  │ Workflow    │  │ Task Scheduler      │ │
│  │ Registry    │  │ Engine      │  │ (Cron/Interval)     │ │
│  └─────────────┘  └─────────────┘  └─────────────────────┘ │
│  ┌─────────────────────────────────────────────────────────┐│
│  │              Message Queue (Priority)                   ││
│  └─────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                    Business Agent Layer                     │
│  ┌──────────────┐ ┌──────────────┐ ┌────────────────────┐  │
│  │ Data         │ │ Content      │ │ Customer Service   │  │
│  │ Analysis     │ │ Generation   │ │ Agent              │  │
│  └──────────────┘ └──────────────┘ └────────────────────┘  │
│  ┌──────────────────────────────────────────────────────────┐│
│  │              Operation Analysis Agent                    ││
│  └──────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────┘
```

## 功能特性

### 1. Agent管理
- 支持多种业务Agent：数据分析、内容生成、客服、运营分析
- Agent状态管理（启动、停止、监控）
- 任务队列和优先级处理

### 2. 工作流引擎
- 可视化工作流定义
- 步骤依赖管理
- 自动执行和状态跟踪

### 3. 任务调度
- Cron表达式调度
- 间隔调度
- 一次性调度
- 失败重试机制

### 4. Web API
- RESTful API接口
- 自动生成API文档
- 完整的CRUD操作

## 快速开始

### 安装依赖

```bash
pip install -r requirements.txt
```

### 运行测试

```bash
python run.py
```

### 启动服务

```bash
python -m main
```

服务启动后访问：
- API文档: http://localhost:8000/docs
- 健康检查: http://localhost:8000/api/health

## API接口

### Agent管理
- `GET /api/agents` - 获取所有Agent
- `GET /api/agents/{agent_type}` - 获取指定Agent
- `POST /api/agents/{agent_type}/start` - 启动Agent
- `POST /api/agents/{agent_type}/stop` - 停止Agent

### 任务管理
- `POST /api/tasks` - 创建任务
- `GET /api/tasks/{task_id}` - 获取任务状态
- `GET /api/tasks` - 获取任务列表
- `DELETE /api/tasks/{task_id}` - 取消任务

### 工作流
- `POST /api/workflows` - 创建工作流
- `GET /api/workflows` - 获取工作流列表
- `GET /api/workflows/{workflow_id}` - 获取工作流详情
- `POST /api/workflows/{workflow_id}/execute` - 执行工作流
- `DELETE /api/workflows/{workflow_id}` - 删除工作流

### 定时任务
- `POST /api/jobs` - 创建定时任务
- `GET /api/jobs` - 获取定时任务列表
- `POST /api/jobs/{job_id}/run` - 立即执行
- `POST /api/jobs/{job_id}/pause` - 暂停任务
- `POST /api/jobs/{job_id}/resume` - 恢复任务
- `DELETE /api/jobs/{job_id}` - 删除任务

### 统计信息
- `GET /api/stats` - 获取系统统计
- `GET /api/queue/stats` - 获取队列统计

## 使用示例

### 创建并执行任务

```python
import asyncio
from multi_agent_system.agent_base import agent_registry, Task
from multi_agent_system.agents import DataAnalysisAgent

async def main():
    # 创建Agent
    agent = DataAnalysisAgent()
    await agent_registry.register(agent)
    await agent.start()
    
    # 创建任务
    task = Task(
        name="销售分析",
        agent_type="data_analysis",
        payload={"type": "sales_analysis", "params": {"date_range": "7d"}}
    )
    
    # 执行任务
    result = await agent.execute_task(task)
    print(result.data)

asyncio.run(main())
```

### 创建工作流

```python
from multi_agent_system.workflow_engine import workflow_engine

# 创建工作流
workflow = await workflow_engine.create_workflow(
    name="日报生成",
    steps=[
        {"name": "数据分析", "agent_type": "data_analysis", "params": {...}},
        {"name": "运营分析", "agent_type": "operation_analysis", "params": {...}},
        {"name": "生成内容", "agent_type": "content_generation", "params": {...}}
    ]
)

# 执行工作流
result = await workflow_engine.execute_workflow(workflow.id)
```

### 创建定时任务

```python
from multi_agent_system.scheduler import task_scheduler, ScheduleType

# 创建定时任务
job = await task_scheduler.add_job(
    name="日报生成",
    agent_type="operation_analysis",
    task_params={"type": "daily_report"},
    schedule_type=ScheduleType.CRON,
    cron_expression="0 8 * * *"  # 每天8点
)
```

## 项目结构

```
multi_agent_system/
├── __init__.py           # 包初始化
├── config.py             # 配置文件
├── agent_base.py         # Agent基类
├── message_queue.py      # 消息队列
├── workflow_engine.py    # 工作流引擎
├── scheduler.py          # 任务调度器
├── api.py                # Web API
├── main.py               # 主程序入口
├── test_system.py        # 测试代码
├── requirements.txt      # 依赖包
├── README.md             # 说明文档
├── agents/               # 业务Agent
│   ├── __init__.py
│   ├── data_analysis.py
│   ├── content_generation.py
│   ├── customer_service.py
│   └── operation_analysis.py
└── logs/                 # 日志目录
```

## 配置说明

在 `config.py` 中可以配置：

- Redis连接（可选）
- Agent参数
- 工作流配置
- API服务器配置
- 日志级别

## 扩展开发

### 添加新的Agent

1. 继承 `AgentBase` 类
2. 实现 `process_task` 方法
3. 在 `agents/__init__.py` 中注册

### 添加新的API接口

在 `api.py` 中添加新的路由处理器。

## 许可证

MIT License