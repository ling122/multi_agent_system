"""
多Agent协同运营自动化系统 - 任务调度器
"""
import asyncio
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass, field
from enum import Enum
import uuid
import croniter

logger = logging.getLogger(__name__)


class ScheduleType(Enum):
    """调度类型"""
    INTERVAL = "interval"      # 间隔执行
    CRON = "cron"              # Cron表达式
    ONCE = "once"              # 单次执行
    MANUAL = "manual"          # 手动触发


class JobStatus(Enum):
    """任务状态"""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    PAUSED = "paused"


@dataclass
class ScheduledJob:
    """定时任务"""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    description: str = ""
    agent_type: str = ""
    task_params: Dict[str, Any] = field(default_factory=dict)
    schedule_type: ScheduleType = ScheduleType.MANUAL
    
    # 调度配置
    interval_seconds: int = 0          # 间隔秒数
    cron_expression: str = ""          # Cron表达式
    run_at: Optional[datetime] = None  # 执行时间
    
    # 状态
    status: JobStatus = JobStatus.PENDING
    last_run: Optional[datetime] = None
    next_run: Optional[datetime] = None
    run_count: int = 0
    max_runs: int = 0                   # 0表示无限
    
    # 配置
    enabled: bool = True
    timeout: int = 300                  # 超时时间（秒）
    retry_on_failure: bool = True
    max_retries: int = 3
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "agent_type": self.agent_type,
            "task_params": self.task_params,
            "schedule_type": self.schedule_type.value,
            "interval_seconds": self.interval_seconds,
            "cron_expression": self.cron_expression,
            "run_at": self.run_at.isoformat() if self.run_at else None,
            "status": self.status.value,
            "last_run": self.last_run.isoformat() if self.last_run else None,
            "next_run": self.next_run.isoformat() if self.next_run else None,
            "run_count": self.run_count,
            "max_runs": self.max_runs,
            "enabled": self.enabled,
            "timeout": self.timeout,
            "retry_on_failure": self.retry_on_failure,
            "max_retries": self.max_retries
        }


class TaskScheduler:
    """任务调度器"""
    
    def __init__(self, message_queue=None):
        self.message_queue = message_queue
        self.jobs: Dict[str, ScheduledJob] = {}
        self._running_jobs: Dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()
        self._running = False
        self._scheduler_task: Optional[asyncio.Task] = None
        
        logger.info("任务调度器初始化完成")
    
    async def start(self):
        """启动调度器"""
        if self._running:
            return
        
        self._running = True
        self._scheduler_task = asyncio.create_task(self._run_scheduler())
        logger.info("任务调度器已启动")
    
    async def stop(self):
        """停止调度器"""
        self._running = False
        
        # 取消所有运行中的任务
        for task in self._running_jobs.values():
            task.cancel()
        
        if self._scheduler_task:
            self._scheduler_task.cancel()
        
        logger.info("任务调度器已停止")
    
    async def _run_scheduler(self):
        """调度器主循环"""
        while self._running:
            try:
                await self._check_and_run_jobs()
                await asyncio.sleep(10)  # 每10秒检查一次
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"调度器异常: {str(e)}")
                await asyncio.sleep(10)
    
    async def _check_and_run_jobs(self):
        """检查并执行任务"""
        now = datetime.now()
        
        async with self._lock:
            for job in self.jobs.values():
                if not job.enabled:
                    continue
                
                if job.status == JobStatus.RUNNING:
                    continue
                
                # 检查是否需要执行
                if job.next_run and now >= job.next_run:
                    # 检查是否达到最大执行次数
                    if job.max_runs > 0 and job.run_count >= job.max_runs:
                        job.enabled = False
                        job.status = JobStatus.COMPLETED
                        continue
                    
                    # 执行任务
                    asyncio.create_task(self._run_job(job))
    
    async def _run_job(self, job: ScheduledJob):
        """执行任务"""
        job.status = JobStatus.RUNNING
        job.last_run = datetime.now()
        
        logger.info(f"开始执行定时任务: {job.name} (ID: {job.id})")
        
        try:
            # 导入agent_registry
            from .agent_base import agent_registry
            
            # 获取Agent
            agent = await agent_registry.get_agent(job.agent_type)
            if not agent:
                raise ValueError(f"Agent不存在: {job.agent_type}")
            
            # 创建任务
            from .agent_base import Task
            task = Task(
                name=job.name,
                agent_type=job.agent_type,
                payload=job.task_params
            )
            
            # 执行任务（带超时）
            try:
                result = await asyncio.wait_for(
                    agent.execute_task(task),
                    timeout=job.timeout
                )
                
                job.run_count += 1
                
                if result.success:
                    job.status = JobStatus.COMPLETED
                    logger.info(f"定时任务执行成功: {job.name}")
                else:
                    if job.retry_on_failure and job.run_count < job.max_retries:
                        job.status = JobStatus.PENDING
                    else:
                        job.status = JobStatus.FAILED
                    logger.error(f"定时任务执行失败: {job.name}, 错误: {result.error}")
                
            except asyncio.TimeoutError:
                job.status = JobStatus.FAILED
                logger.error(f"定时任务执行超时: {job.name}")
            
        except Exception as e:
            job.status = JobStatus.FAILED
            logger.error(f"定时任务执行异常: {job.name}, 错误: {str(e)}")
        
        # 计算下次执行时间
        job.next_run = self._calculate_next_run(job)
    
    def _calculate_next_run(self, job: ScheduledJob) -> Optional[datetime]:
        """计算下次执行时间"""
        now = datetime.now()
        
        if job.schedule_type == ScheduleType.INTERVAL:
            if job.interval_seconds > 0:
                return now + timedelta(seconds=job.interval_seconds)
        
        elif job.schedule_type == ScheduleType.CRON:
            if job.cron_expression:
                try:
                    cron = croniter.croniter(job.cron_expression, now)
                    return cron.get_next(datetime)
                except Exception as e:
                    logger.error(f"Cron表达式解析失败: {job.cron_expression}, 错误: {str(e)}")
        
        elif job.schedule_type == ScheduleType.ONCE:
            if job.run_at and job.run_at > now:
                return job.run_at
        
        return None
    
    async def add_job(
        self,
        name: str,
        agent_type: str,
        task_params: Dict[str, Any],
        schedule_type: ScheduleType = ScheduleType.MANUAL,
        interval_seconds: int = 0,
        cron_expression: str = "",
        run_at: Optional[datetime] = None,
        description: str = "",
        max_runs: int = 0,
        timeout: int = 300,
        enabled: bool = True
    ) -> ScheduledJob:
        """
        添加定时任务
        
        Args:
            name: 任务名称
            agent_type: Agent类型
            task_params: 任务参数
            schedule_type: 调度类型
            interval_seconds: 间隔秒数
            cron_expression: Cron表达式
            run_at: 执行时间
            description: 描述
            max_runs: 最大执行次数（0表示无限）
            timeout: 超时时间
            enabled: 是否启用
            
        Returns:
            ScheduledJob: 定时任务对象
        """
        async with self._lock:
            job = ScheduledJob(
                name=name,
                description=description,
                agent_type=agent_type,
                task_params=task_params,
                schedule_type=schedule_type,
                interval_seconds=interval_seconds,
                cron_expression=cron_expression,
                run_at=run_at,
                max_runs=max_runs,
                timeout=timeout,
                enabled=enabled
            )
            
            # 计算下次执行时间
            job.next_run = self._calculate_next_run(job)
            
            self.jobs[job.id] = job
            logger.info(f"定时任务已添加: {job.name} (ID: {job.id})")
            
            return job
    
    async def remove_job(self, job_id: str) -> bool:
        """移除定时任务"""
        async with self._lock:
            if job_id in self.jobs:
                # 如果正在运行，取消它
                if job_id in self._running_jobs:
                    self._running_jobs[job_id].cancel()
                    del self._running_jobs[job_id]
                
                del self.jobs[job_id]
                logger.info(f"定时任务已移除: {job_id}")
                return True
        return False
    
    async def get_job(self, job_id: str) -> Optional[ScheduledJob]:
        """获取定时任务"""
        async with self._lock:
            return self.jobs.get(job_id)
    
    async def list_jobs(self, status: Optional[JobStatus] = None) -> List[ScheduledJob]:
        """列出定时任务"""
        async with self._lock:
            if status:
                return [j for j in self.jobs.values() if j.status == status]
            return list(self.jobs.values())
    
    async def pause_job(self, job_id: str) -> bool:
        """暂停定时任务"""
        async with self._lock:
            if job_id in self.jobs:
                self.jobs[job_id].enabled = False
                self.jobs[job_id].status = JobStatus.PAUSED
                logger.info(f"定时任务已暂停: {job_id}")
                return True
        return False
    
    async def resume_job(self, job_id: str) -> bool:
        """恢复定时任务"""
        async with self._lock:
            if job_id in self.jobs:
                self.jobs[job_id].enabled = True
                self.jobs[job_id].status = JobStatus.PENDING
                self.jobs[job_id].next_run = self._calculate_next_run(self.jobs[job_id])
                logger.info(f"定时任务已恢复: {job_id}")
                return True
        return False
    
    async def run_job_now(self, job_id: str) -> bool:
        """立即执行定时任务"""
        async with self._lock:
            if job_id not in self.jobs:
                return False
            
            job = self.jobs[job_id]
        
        # 异步执行
        asyncio.create_task(self._run_job(job))
        return True
    
    async def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        async with self._lock:
            total = len(self.jobs)
            enabled = sum(1 for j in self.jobs.values() if j.enabled)
            running = sum(1 for j in self.jobs.values() if j.status == JobStatus.RUNNING)
            completed = sum(1 for j in self.jobs.values() if j.status == JobStatus.COMPLETED)
            
            return {
                "total_jobs": total,
                "enabled_jobs": enabled,
                "running_jobs": running,
                "completed_jobs": completed,
                "failed_jobs": sum(1 for j in self.jobs.values() if j.status == JobStatus.FAILED),
                "paused_jobs": sum(1 for j in self.jobs.values() if j.status == JobStatus.PAUSED)
            }


# 预定义调度模板
class ScheduleTemplates:
    """调度模板"""
    
    @staticmethod
    def daily_report() -> Dict[str, Any]:
        """日报生成调度"""
        return {
            "name": "日报生成",
            "agent_type": "operation_analysis",
            "task_params": {"type": "daily_report", "params": {}},
            "schedule_type": ScheduleType.CRON,
            "cron_expression": "0 8 * * *",  # 每天8点
            "description": "每天生成运营日报"
        }
    
    @staticmethod
    def hourly_data_sync() -> Dict[str, Any]:
        """每小时数据同步"""
        return {
            "name": "数据同步",
            "agent_type": "data_analysis",
            "task_params": {"type": "realtime", "params": {}},
            "schedule_type": ScheduleType.CRON,
            "cron_expression": "0 * * * *",  # 每小时
            "description": "每小时同步数据"
        }
    
    @staticmethod
    def content_publish() -> Dict[str, Any]:
        """内容发布调度"""
        return {
            "name": "内容发布",
            "agent_type": "content_generation",
            "task_params": {"type": "social_post", "params": {}},
            "schedule_type": ScheduleType.CRON,
            "cron_expression": "0 9,12,18 * * *",  # 每天9点、12点、18点
            "description": "每天定时发布内容"
        }
    
    @staticmethod
    def health_check() -> Dict[str, Any]:
        """健康检查"""
        return {
            "name": "系统健康检查",
            "agent_type": "operation_analysis",
            "task_params": {"type": "alert", "params": {}},
            "schedule_type": ScheduleType.CRON,
            "cron_expression": "*/15 * * * *",  # 每15分钟
            "description": "系统健康检查"
        }


# 全局调度器
task_scheduler = TaskScheduler()