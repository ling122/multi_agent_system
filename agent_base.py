"""
多Agent协同运营自动化系统 - Agent基类
"""
import asyncio
import uuid
import logging
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass, field
from abc import ABC, abstractmethod
import json

logger = logging.getLogger(__name__)


class AgentStatus(Enum):
    """Agent状态枚举"""
    IDLE = "idle"           # 空闲
    RUNNING = "running"     # 运行中
    PAUSED = "paused"       # 暂停
    STOPPED = "stopped"     # 停止
    ERROR = "error"         # 错误


class TaskStatus(Enum):
    """任务状态枚举"""
    PENDING = "pending"         # 待处理
    RUNNING = "running"         # 执行中
    COMPLETED = "completed"     # 已完成
    FAILED = "failed"           # 失败
    CANCELLED = "cancelled"     # 已取消


@dataclass
class Task:
    """任务数据模型"""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    agent_type: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    status: TaskStatus = TaskStatus.PENDING
    priority: int = 5  # 1-10, 10最高
    created_at: datetime = field(default_factory=datetime.now)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    retry_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典"""
        return {
            "id": self.id,
            "name": self.name,
            "agent_type": self.agent_type,
            "payload": self.payload,
            "status": self.status.value,
            "priority": self.priority,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "result": self.result,
            "error": self.error,
            "retry_count": self.retry_count,
            "metadata": self.metadata
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Task":
        """从字典创建"""
        task = cls()
        task.id = data.get("id", str(uuid.uuid4()))
        task.name = data.get("name", "")
        task.agent_type = data.get("agent_type", "")
        task.payload = data.get("payload", {})
        task.status = TaskStatus(data.get("status", "pending"))
        task.priority = data.get("priority", 5)
        
        created_at = data.get("created_at")
        if created_at:
            task.created_at = datetime.fromisoformat(created_at)
        
        started_at = data.get("started_at")
        if started_at:
            task.started_at = datetime.fromisoformat(started_at)
            
        completed_at = data.get("completed_at")
        if completed_at:
            task.completed_at = datetime.fromisoformat(completed_at)
            
        task.result = data.get("result")
        task.error = data.get("error")
        task.retry_count = data.get("retry_count", 0)
        task.metadata = data.get("metadata", {})
        
        return task


@dataclass
class TaskResult:
    """任务结果数据模型"""
    task_id: str
    success: bool
    data: Any = None
    error: Optional[str] = None
    execution_time: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典"""
        return {
            "task_id": self.task_id,
            "success": self.success,
            "data": self.data,
            "error": self.error,
            "execution_time": self.execution_time,
            "metadata": self.metadata
        }


class AgentBase(ABC):
    """Agent基类"""
    
    def __init__(
        self,
        agent_type: str,
        name: str,
        description: str = "",
        max_workers: int = 3,
        timeout: int = 300,
        message_queue=None
    ):
        self.agent_type = agent_type
        self.name = name
        self.description = description
        self.max_workers = max_workers
        self.timeout = timeout
        self.message_queue = message_queue
        
        self.status = AgentStatus.IDLE
        self.tasks: Dict[str, Task] = {}
        self.running_tasks: Dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()
        self._running = False
        
        logger.info(f"Agent初始化: {name} ({agent_type})")
    
    @abstractmethod
    async def process_task(self, task: Task) -> TaskResult:
        """
        处理任务（子类必须实现）
        
        Args:
            task: 任务对象
            
        Returns:
            TaskResult: 任务结果
        """
        pass
    
    async def execute_task(self, task: Task) -> TaskResult:
        """
        执行任务（包含错误处理和重试逻辑）
        """
        start_time = datetime.now()
        
        try:
            task.status = TaskStatus.RUNNING
            task.started_at = datetime.now()
            
            logger.info(f"Agent {self.name} 开始执行任务: {task.id} - {task.name}")
            
            # 调用子类实现的任务处理逻辑
            result = await self.process_task(task)
            
            task.status = TaskStatus.COMPLETED
            task.completed_at = datetime.now()
            task.result = result.data
            
            execution_time = (datetime.now() - start_time).total_seconds()
            result.execution_time = execution_time
            
            logger.info(
                f"Agent {self.name} 完成任务: {task.id}, "
                f"耗时: {execution_time:.2f}秒"
            )
            
            return result
            
        except Exception as e:
            task.status = TaskStatus.FAILED
            task.error = str(e)
            task.completed_at = datetime.now()
            
            execution_time = (datetime.now() - start_time).total_seconds()
            
            logger.error(
                f"Agent {self.name} 执行任务失败: {task.id}, "
                f"错误: {str(e)}"
            )
            
            return TaskResult(
                task_id=task.id,
                success=False,
                error=str(e),
                execution_time=execution_time
            )
    
    async def submit_task(self, task: Task) -> str:
        """
        提交任务
        
        Args:
            task: 任务对象
            
        Returns:
            str: 任务ID
        """
        async with self._lock:
            self.tasks[task.id] = task
            
        if self.message_queue:
            await self.message_queue.enqueue(task)
        
        logger.info(f"任务已提交: {task.id} - {task.name}")
        return task.id
    
    async def get_task_status(self, task_id: str) -> Optional[Task]:
        """获取任务状态"""
        async with self._lock:
            return self.tasks.get(task_id)
    
    async def cancel_task(self, task_id: str) -> bool:
        """取消任务"""
        async with self._lock:
            if task_id in self.running_tasks:
                self.running_tasks[task_id].cancel()
                return True
            elif task_id in self.tasks:
                self.tasks[task_id].status = TaskStatus.CANCELLED
                return True
        return False
    
    async def start(self):
        """启动Agent"""
        self._running = True
        self.status = AgentStatus.RUNNING
        logger.info(f"Agent已启动: {self.name}")
    
    async def stop(self):
        """停止Agent"""
        self._running = False
        self.status = AgentStatus.STOPPED
        
        # 取消所有运行中的任务
        for task in self.running_tasks.values():
            task.cancel()
        
        logger.info(f"Agent已停止: {self.name}")
    
    async def get_stats(self) -> Dict[str, Any]:
        """获取Agent统计信息"""
        async with self._lock:
            total = len(self.tasks)
            completed = sum(1 for t in self.tasks.values() if t.status == TaskStatus.COMPLETED)
            failed = sum(1 for t in self.tasks.values() if t.status == TaskStatus.FAILED)
            running = sum(1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING)
            
            return {
                "agent_type": self.agent_type,
                "name": self.name,
                "status": self.status.value,
                "total_tasks": total,
                "completed_tasks": completed,
                "failed_tasks": failed,
                "running_tasks": running,
                "max_workers": self.max_workers,
                "timeout": self.timeout
            }


class AgentRegistry:
    """Agent注册中心"""
    
    def __init__(self):
        self._agents: Dict[str, AgentBase] = {}
        self._lock = asyncio.Lock()
    
    async def register(self, agent: AgentBase):
        """注册Agent"""
        async with self._lock:
            self._agents[agent.agent_type] = agent
            logger.info(f"Agent已注册: {agent.agent_type} - {agent.name}")
    
    async def unregister(self, agent_type: str):
        """注销Agent"""
        async with self._lock:
            if agent_type in self._agents:
                del self._agents[agent_type]
                logger.info(f"Agent已注销: {agent_type}")
    
    async def get_agent(self, agent_type: str) -> Optional[AgentBase]:
        """获取Agent"""
        async with self._lock:
            return self._agents.get(agent_type)
    
    async def get_all_agents(self) -> List[AgentBase]:
        """获取所有Agent"""
        async with self._lock:
            return list(self._agents.values())
    
    async def get_agent_stats(self, agent_type: str) -> Optional[Dict[str, Any]]:
        """获取Agent统计信息"""
        agent = await self.get_agent(agent_type)
        if agent:
            return await agent.get_stats()
        return None


# 全局Agent注册中心
agent_registry = AgentRegistry()