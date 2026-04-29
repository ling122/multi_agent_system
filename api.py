"""
多Agent协同运营自动化系统 - Web API接口
"""
import asyncio
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional
from fastapi import FastAPI, HTTPException, BackgroundTasks, Query, Body
from pydantic import BaseModel, Field
from fastapi.middleware.cors import CORSMiddleware

logger = logging.getLogger(__name__)

# 创建FastAPI应用
app = FastAPI(
    title="多Agent协同运营自动化系统",
    description="提供Agent管理、任务调度、工作流执行等API接口",
    version="1.0.0"
)

# 添加CORS中间件
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==================== 数据模型 ====================

class TaskCreate(BaseModel):
    """任务创建请求"""
    name: str = Field(..., description="任务名称")
    agent_type: str = Field(..., description="Agent类型")
    payload: Dict[str, Any] = Field(default_factory=dict, description="任务参数")
    priority: int = Field(default=5, ge=1, le=10, description="优先级")


class TaskResponse(BaseModel):
    """任务响应"""
    id: str
    name: str
    agent_type: str
    status: str
    created_at: str
    result: Optional[Dict[str, Any]] = None


class WorkflowCreate(BaseModel):
    """工作流创建请求"""
    name: str = Field(..., description="工作流名称")
    description: str = Field(default="", description="描述")
    steps: List[Dict[str, Any]] = Field(..., description="步骤列表")


class WorkflowExecute(BaseModel):
    """工作流执行请求"""
    context: Dict[str, Any] = Field(default_factory=dict, description="上下文数据")


class JobCreate(BaseModel):
    """定时任务创建请求"""
    name: str = Field(..., description="任务名称")
    agent_type: str = Field(..., description="Agent类型")
    task_params: Dict[str, Any] = Field(default_factory=dict, description="任务参数")
    schedule_type: str = Field(default="manual", description="调度类型: interval, cron, once, manual")
    interval_seconds: int = Field(default=0, description="间隔秒数")
    cron_expression: str = Field(default="", description="Cron表达式")
    description: str = Field(default="", description="描述")
    max_runs: int = Field(default=0, description="最大执行次数，0表示无限")
    timeout: int = Field(default=300, description="超时时间（秒）")


# ==================== 全局变量 ====================

# Agent注册表和工作流引擎将在主程序中初始化
_agent_registry = None
_workflow_engine = None
_task_scheduler = None
_message_queue = None


def set_dependencies(agent_registry, workflow_engine, task_scheduler, message_queue):
    """设置依赖注入"""
    global _agent_registry, _workflow_engine, _task_scheduler, _message_queue
    _agent_registry = agent_registry
    _workflow_engine = workflow_engine
    _task_scheduler = task_scheduler
    _message_queue = message_queue


# ==================== Agent管理接口 ====================

@app.get("/api/agents", response_model=List[Dict[str, Any]])
async def list_agents():
    """获取所有Agent列表"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    agents = await _agent_registry.get_all_agents()
    return [await agent.get_stats() for agent in agents]


@app.get("/api/agents/{agent_type}", response_model=Dict[str, Any])
async def get_agent(agent_type: str):
    """获取指定Agent信息"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    stats = await _agent_registry.get_agent_stats(agent_type)
    if not stats:
        raise HTTPException(status_code=404, detail=f"Agent不存在: {agent_type}")
    
    return stats


@app.post("/api/agents/{agent_type}/start")
async def start_agent(agent_type: str):
    """启动Agent"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    agent = await _agent_registry.get_agent(agent_type)
    if not agent:
        raise HTTPException(status_code=404, detail=f"Agent不存在: {agent_type}")
    
    await agent.start()
    return {"message": "Agent已启动", "agent_type": agent_type}


@app.post("/api/agents/{agent_type}/stop")
async def stop_agent(agent_type: str):
    """停止Agent"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    agent = await _agent_registry.get_agent(agent_type)
    if not agent:
        raise HTTPException(status_code=404, detail=f"Agent不存在: {agent_type}")
    
    await agent.stop()
    return {"message": "Agent已停止", "agent_type": agent_type}


# ==================== 任务接口 ====================

@app.post("/api/tasks", response_model=Dict[str, Any])
async def create_task(task: TaskCreate):
    """创建并提交任务"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    # 获取Agent
    agent = await _agent_registry.get_agent(task.agent_type)
    if not agent:
        raise HTTPException(status_code=404, detail=f"Agent不存在: {task.agent_type}")
    
    # 创建任务
    from .agent_base import Task
    new_task = Task(
        name=task.name,
        agent_type=task.agent_type,
        payload=task.payload,
        priority=task.priority
    )
    
    # 提交任务
    task_id = await agent.submit_task(new_task)
    
    # 异步执行任务
    asyncio.create_task(agent.execute_task(new_task))
    
    return {
        "task_id": task_id,
        "message": "任务已创建并提交执行"
    }


@app.get("/api/tasks/{task_id}", response_model=Dict[str, Any])
async def get_task(task_id: str):
    """获取任务状态和结果"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    # 遍历所有Agent查找任务
    agents = await _agent_registry.get_all_agents()
    for agent in agents:
        task = await agent.get_task_status(task_id)
        if task:
            return task.to_dict()
    
    raise HTTPException(status_code=404, detail=f"任务不存在: {task_id}")


@app.get("/api/tasks", response_model=List[Dict[str, Any]])
async def list_tasks(
    agent_type: Optional[str] = Query(None, description="Agent类型"),
    status: Optional[str] = Query(None, description="任务状态")
):
    """获取任务列表"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    agents = await _agent_registry.get_all_agents()
    tasks = []
    
    for agent in agents:
        if agent_type and agent.agent_type != agent_type:
            continue
        
        stats = await agent.get_stats()
        if status and stats.get("running_tasks", 0) == 0:
            continue
        
        # 获取任务列表
        for task in agent.tasks.values():
            if status and task.status.value != status:
                continue
            tasks.append(task.to_dict())
    
    return tasks


@app.delete("/api/tasks/{task_id}")
async def cancel_task(task_id: str):
    """取消任务"""
    if not _agent_registry:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    agents = await _agent_registry.get_all_agents()
    for agent in agents:
        if await agent.cancel_task(task_id):
            return {"message": "任务已取消", "task_id": task_id}
    
    raise HTTPException(status_code=404, detail=f"任务不存在: {task_id}")


# ==================== 工作流接口 ====================

@app.post("/api/workflows", response_model=Dict[str, Any])
async def create_workflow(workflow: WorkflowCreate):
    """创建工作流"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    wf = await _workflow_engine.create_workflow(
        name=workflow.name,
        steps=workflow.steps,
        description=workflow.description
    )
    
    return {
        "workflow_id": wf.id,
        "message": "工作流已创建"
    }


@app.get("/api/workflows", response_model=List[Dict[str, Any]])
async def list_workflows(status: Optional[str] = Query(None, description="工作流状态")):
    """获取工作流列表"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .workflow_engine import WorkflowStatus
    status_enum = WorkflowStatus(status) if status else None
    workflows = await _workflow_engine.list_workflows(status_enum)
    
    return [wf.to_dict() for wf in workflows]


@app.get("/api/workflows/{workflow_id}", response_model=Dict[str, Any])
async def get_workflow(workflow_id: str):
    """获取工作流详情"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    workflow = await _workflow_engine.get_workflow(workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail=f"工作流不存在: {workflow_id}")
    
    return workflow.to_dict()


@app.post("/api/workflows/{workflow_id}/execute", response_model=Dict[str, Any])
async def execute_workflow(workflow_id: str, request: WorkflowExecute = None):
    """执行工作流"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    context = request.context if request else {}
    result = await _workflow_engine.execute_workflow(workflow_id, context)
    
    return result


@app.delete("/api/workflows/{workflow_id}")
async def delete_workflow(workflow_id: str):
    """删除工作流"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    if await _workflow_engine.delete_workflow(workflow_id):
        return {"message": "工作流已删除", "workflow_id": workflow_id}
    
    raise HTTPException(status_code=404, detail=f"工作流不存在: {workflow_id}")


# ==================== 定时任务接口 ====================

@app.post("/api/jobs", response_model=Dict[str, Any])
async def create_job(job: JobCreate):
    """创建定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .scheduler import ScheduleType
    schedule_type_map = {
        "interval": ScheduleType.INTERVAL,
        "cron": ScheduleType.CRON,
        "once": ScheduleType.ONCE,
        "manual": ScheduleType.MANUAL
    }
    
    schedule_type = schedule_type_map.get(job.schedule_type, ScheduleType.MANUAL)
    
    scheduled_job = await _task_scheduler.add_job(
        name=job.name,
        agent_type=job.agent_type,
        task_params=job.task_params,
        schedule_type=schedule_type,
        interval_seconds=job.interval_seconds,
        cron_expression=job.cron_expression,
        description=job.description,
        max_runs=job.max_runs,
        timeout=job.timeout
    )
    
    return {
        "job_id": scheduled_job.id,
        "message": "定时任务已创建"
    }


@app.get("/api/jobs", response_model=List[Dict[str, Any]])
async def list_jobs(status: Optional[str] = Query(None, description="任务状态")):
    """获取定时任务列表"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .scheduler import JobStatus
    status_enum = JobStatus(status) if status else None
    jobs = await _task_scheduler.list_jobs(status_enum)
    
    return [job.to_dict() for job in jobs]


@app.get("/api/jobs/{job_id}", response_model=Dict[str, Any])
async def get_job(job_id: str):
    """获取定时任务详情"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    job = await _task_scheduler.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"定时任务不存在: {job_id}")
    
    return job.to_dict()


@app.post("/api/jobs/{job_id}/run")
async def run_job_now(job_id: str):
    """立即执行定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    if await _task_scheduler.run_job_now(job_id):
        return {"message": "任务已开始执行", "job_id": job_id}
    
    raise HTTPException(status_code=404, detail=f"定时任务不存在: {job_id}")


@app.post("/api/jobs/{job_id}/pause")
async def pause_job(job_id: str):
    """暂停定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    if await _task_scheduler.pause_job(job_id):
        return {"message": "任务已暂停", "job_id": job_id}
    
    raise HTTPException(status_code=404, detail=f"定时任务不存在: {job_id}")


@app.post("/api/jobs/{job_id}/resume")
async def resume_job(job_id: str):
    """恢复定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    if await _task_scheduler.resume_job(job_id):
        return {"message": "任务已恢复", "job_id": job_id}
    
    raise HTTPException(status_code=404, detail=f"定时任务不存在: {job_id}")


@app.delete("/api/jobs/{job_id}")
async def delete_job(job_id: str):
    """删除定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    if await _task_scheduler.remove_job(job_id):
        return {"message": "定时任务已删除", "job_id": job_id}
    
    raise HTTPException(status_code=404, detail=f"定时任务不存在: {job_id}")


# ==================== 统计接口 ====================

@app.get("/api/stats")
async def get_stats():
    """获取系统统计信息"""
    if not _agent_registry or not _workflow_engine or not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    # Agent统计
    agents = await _agent_registry.get_all_agents()
    agent_stats = []
    for agent in agents:
        agent_stats.append(await agent.get_stats())
    
    # 工作流统计
    workflow_stats = await _workflow_engine.get_stats()
    
    # 定时任务统计
    scheduler_stats = await _task_scheduler.get_stats()
    
    return {
        "agents": agent_stats,
        "workflows": workflow_stats,
        "scheduler": scheduler_stats,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/api/health")
async def health_check():
    """健康检查"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat()
    }


# ==================== 消息队列接口 ====================

@app.get("/api/queue/stats")
async def get_queue_stats():
    """获取队列统计"""
    if not _message_queue:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    return await _message_queue.get_stats()


@app.delete("/api/queue/clear")
async def clear_queue():
    """清空队列"""
    if not _message_queue:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    await _message_queue.clear()
    return {"message": "队列已清空"}


# ==================== 预定义工作流接口 ====================

@app.post("/api/workflows/templates/daily-report")
async def create_daily_report_workflow():
    """创建日报生成工作流"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .workflow_engine import WorkflowTemplates
    steps = WorkflowTemplates.daily_report()
    
    wf = await _workflow_engine.create_workflow(
        name="日报生成工作流",
        steps=steps,
        description="自动生成每日运营报告"
    )
    
    return {
        "workflow_id": wf.id,
        "message": "日报生成工作流已创建"
    }


@app.post("/api/workflows/templates/content-publish")
async def create_content_publish_workflow():
    """创建内容发布工作流"""
    if not _workflow_engine:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .workflow_engine import WorkflowTemplates
    steps = WorkflowTemplates.content_publish()
    
    wf = await _workflow_engine.create_workflow(
        name="内容发布工作流",
        steps=steps,
        description="自动生成并发布内容"
    )
    
    return {
        "workflow_id": wf.id,
        "message": "内容发布工作流已创建"
    }


# ==================== 预定义定时任务接口 ====================

@app.post("/api/jobs/templates/daily-report")
async def create_daily_report_job():
    """创建日报生成定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .scheduler import ScheduleTemplates
    template = ScheduleTemplates.daily_report()
    
    from .scheduler import ScheduleType
    job = await _task_scheduler.add_job(
        name=template["name"],
        agent_type=template["agent_type"],
        task_params=template["task_params"],
        schedule_type=ScheduleType.CRON,
        cron_expression=template["cron_expression"],
        description=template["description"]
    )
    
    return {
        "job_id": job.id,
        "message": "日报生成定时任务已创建"
    }


@app.post("/api/jobs/templates/health-check")
async def create_health_check_job():
    """创建健康检查定时任务"""
    if not _task_scheduler:
        raise HTTPException(status_code=500, detail="系统未初始化")
    
    from .scheduler import ScheduleTemplates
    template = ScheduleTemplates.health_check()
    
    from .scheduler import ScheduleType
    job = await _task_scheduler.add_job(
        name=template["name"],
        agent_type=template["agent_type"],
        task_params=template["task_params"],
        schedule_type=ScheduleType.CRON,
        cron_expression=template["cron_expression"],
        description=template["description"]
    )
    
    return {
        "job_id": job.id,
        "message": "健康检查定时任务已创建"
    }


# ==================== 根路径 ====================

@app.get("/")
async def root():
    """根路径"""
    return {
        "name": "多Agent协同运营自动化系统",
        "version": "1.0.0",
        "docs": "/docs",
        "api": "/api"
    }