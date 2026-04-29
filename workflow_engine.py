"""
多Agent协同运营自动化系统 - 工作流引擎
"""
import asyncio
import logging
import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass, field
from .agent_base import Task, TaskResult, TaskStatus, agent_registry

logger = logging.getLogger(__name__)


class WorkflowStatus(Enum):
    """工作流状态"""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    PAUSED = "paused"


class StepStatus(Enum):
    """步骤状态"""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class WorkflowStep:
    """工作流步骤"""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    agent_type: str = ""
    params: Dict[str, Any] = field(default_factory=dict)
    status: StepStatus = StepStatus.PENDING
    result: Optional[TaskResult] = None
    error: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    depends_on: List[str] = field(default_factory=list)  # 依赖的步骤ID
    retry_count: int = 0
    max_retries: int = 3
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "agent_type": self.agent_type,
            "params": self.params,
            "status": self.status.value,
            "result": self.result.to_dict() if self.result else None,
            "error": self.error,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "depends_on": self.depends_on,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries
        }


@dataclass
class Workflow:
    """工作流"""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    description: str = ""
    steps: List[WorkflowStep] = field(default_factory=list)
    status: WorkflowStatus = WorkflowStatus.PENDING
    created_at: datetime = field(default_factory=datetime.now)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "steps": [s.to_dict() for s in self.steps],
            "status": self.status.value,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "result": self.result,
            "error": self.error,
            "metadata": self.metadata
        }


class WorkflowEngine:
    """工作流引擎"""
    
    def __init__(self, message_queue=None):
        self.message_queue = message_queue
        self.workflows: Dict[str, Workflow] = {}
        self._running_workflows: Dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()
        self._callbacks: Dict[str, List[Callable]] = {}
        
        logger.info("工作流引擎初始化完成")
    
    async def create_workflow(
        self,
        name: str,
        steps: List[Dict[str, Any]],
        description: str = "",
        metadata: Dict[str, Any] = None
    ) -> Workflow:
        """
        创建工作流
        
        Args:
            name: 工作流名称
            steps: 步骤列表，每个步骤包含 agent_type, params, name, depends_on
            description: 描述
            metadata: 元数据
            
        Returns:
            Workflow: 工作流对象
        """
        async with self._lock:
            workflow = Workflow(
                name=name,
                description=description,
                metadata=metadata or {}
            )
            
            # 创建步骤
            for step_data in steps:
                step = WorkflowStep(
                    name=step_data.get("name", ""),
                    agent_type=step_data.get("agent_type", ""),
                    params=step_data.get("params", {}),
                    depends_on=step_data.get("depends_on", []),
                    max_retries=step_data.get("max_retries", 3)
                )
                workflow.steps.append(step)
            
            self.workflows[workflow.id] = workflow
            logger.info(f"工作流已创建: {workflow.id} - {name}")
            
            return workflow
    
    async def execute_workflow(
        self,
        workflow_id: str,
        context: Dict[str, Any] = None
    ) -> Dict[str, Any]:
        """
        执行工作流
        
        Args:
            workflow_id: 工作流ID
            context: 上下文数据
            
        Returns:
            Dict: 执行结果
        """
        async with self._lock:
            if workflow_id not in self.workflows:
                raise ValueError(f"工作流不存在: {workflow_id}")
            
            workflow = self.workflows[workflow_id]
            
            if workflow.status == WorkflowStatus.RUNNING:
                raise ValueError(f"工作流正在运行: {workflow_id}")
        
        workflow.status = WorkflowStatus.RUNNING
        workflow.started_at = datetime.now()
        context = context or {}
        
        logger.info(f"开始执行工作流: {workflow_id} - {workflow.name}")
        
        try:
            # 执行所有步骤
            step_results = {}
            
            for step in workflow.steps:
                # 检查依赖是否满足
                if not await self._check_dependencies(step, step_results):
                    step.status = StepStatus.SKIPPED
                    logger.warning(f"步骤 {step.name} 因依赖未满足而跳过")
                    continue
                
                # 执行步骤
                result = await self._execute_step(step, context, step_results)
                step_results[step.id] = result
                
                # 检查步骤结果
                if not result.get("success", False):
                    if step.retry_count < step.max_retries:
                        # 重试
                        step.retry_count += 1
                        logger.warning(f"步骤 {step.name} 失败，准备重试 ({step.retry_count}/{step.max_retries})")
                        continue
                    else:
                        # 失败
                        workflow.status = WorkflowStatus.FAILED
                        workflow.error = f"步骤 {step.name} 执行失败: {result.get('error')}"
                        workflow.completed_at = datetime.now()
                        logger.error(f"工作流执行失败: {workflow.error}")
                        return workflow.to_dict()
                
                # 将结果传递给上下文
                context[f"step_{step.id}_result"] = result.get("data")
            
            # 所有步骤完成
            workflow.status = WorkflowStatus.COMPLETED
            workflow.completed_at = datetime.now()
            workflow.result = {
                "steps": step_results,
                "context": context
            }
            
            logger.info(f"工作流执行完成: {workflow_id}")
            
            # 触发回调
            await self._trigger_callbacks(workflow_id, workflow)
            
            return workflow.to_dict()
            
        except Exception as e:
            workflow.status = WorkflowStatus.FAILED
            workflow.error = str(e)
            workflow.completed_at = datetime.now()
            logger.error(f"工作流执行异常: {str(e)}")
            return workflow.to_dict()
    
    async def _execute_step(
        self,
        step: WorkflowStep,
        context: Dict[str, Any],
        previous_results: Dict[str, Any]
    ) -> Dict[str, Any]:
        """执行单个步骤"""
        step.status = StepStatus.RUNNING
        step.started_at = datetime.now()
        
        logger.info(f"开始执行步骤: {step.name} (Agent: {step.agent_type})")
        
        try:
            # 获取Agent
            agent = await agent_registry.get_agent(step.agent_type)
            if not agent:
                raise ValueError(f"Agent不存在: {step.agent_type}")
            
            # 准备任务参数
            task_params = step.params.copy()
            
            # 注入上下文数据
            for key, value in context.items():
                if key.startswith("step_") and key.endswith("_result"):
                    task_params[f"context_{key}"] = value
            
            # 创建任务
            task = Task(
                name=step.name,
                agent_type=step.agent_type,
                payload=task_params
            )
            
            # 执行任务
            result = await agent.execute_task(task)
            step.result = result
            step.status = StepStatus.COMPLETED if result.success else StepStatus.FAILED
            step.completed_at = datetime.now()
            
            if not result.success:
                step.error = result.error
                logger.error(f"步骤执行失败: {step.name}, 错误: {result.error}")
            
            return result.to_dict()
            
        except Exception as e:
            step.status = StepStatus.FAILED
            step.error = str(e)
            step.completed_at = datetime.now()
            logger.error(f"步骤执行异常: {step.name}, 错误: {str(e)}")
            
            return {
                "success": False,
                "error": str(e)
            }
    
    async def _check_dependencies(
        self,
        step: WorkflowStep,
        results: Dict[str, Any]
    ) -> bool:
        """检查步骤依赖是否满足"""
        if not step.depends_on:
            return True
        
        for dep_id in step.depends_on:
            # 查找依赖的步骤
            dep_step = None
            for s in self.workflows[step.id].steps if step.id in self.workflows else []:
                if s.id == dep_id:
                    dep_step = s
                    break
            
            if dep_step and dep_step.status != StepStatus.COMPLETED:
                return False
        
        return True
    
    async def cancel_workflow(self, workflow_id: str) -> bool:
        """取消工作流"""
        async with self._lock:
            if workflow_id not in self.workflows:
                return False
            
            workflow = self.workflows[workflow_id]
            
            if workflow.status == WorkflowStatus.RUNNING:
                # 取消运行中的任务
                if workflow_id in self._running_workflows:
                    self._running_workflows[workflow_id].cancel()
                
                workflow.status = WorkflowStatus.CANCELLED
                workflow.completed_at = datetime.now()
                logger.info(f"工作流已取消: {workflow_id}")
                return True
        
        return False
    
    async def get_workflow(self, workflow_id: str) -> Optional[Workflow]:
        """获取工作流"""
        async with self._lock:
            return self.workflows.get(workflow_id)
    
    async def list_workflows(self, status: Optional[WorkflowStatus] = None) -> List[Workflow]:
        """列出工作流"""
        async with self._lock:
            if status:
                return [w for w in self.workflows.values() if w.status == status]
            return list(self.workflows.values())
    
    async def delete_workflow(self, workflow_id: str) -> bool:
        """删除工作流"""
        async with self._lock:
            if workflow_id in self.workflows:
                del self.workflows[workflow_id]
                logger.info(f"工作流已删除: {workflow_id}")
                return True
        return False
    
    async def register_callback(self, workflow_id: str, callback: Callable):
        """注册回调"""
        if workflow_id not in self._callbacks:
            self._callbacks[workflow_id] = []
        self._callbacks[workflow_id].append(callback)
    
    async def _trigger_callbacks(self, workflow_id: str, workflow: Workflow):
        """触发回调"""
        if workflow_id in self._callbacks:
            for callback in self._callbacks[workflow_id]:
                try:
                    await callback(workflow)
                except Exception as e:
                    logger.error(f"回调执行失败: {str(e)}")
    
    async def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        async with self._lock:
            total = len(self.workflows)
            completed = sum(1 for w in self.workflows.values() if w.status == WorkflowStatus.COMPLETED)
            running = sum(1 for w in self.workflows.values() if w.status == WorkflowStatus.RUNNING)
            failed = sum(1 for w in self.workflows.values() if w.status == WorkflowStatus.FAILED)
            
            return {
                "total_workflows": total,
                "completed": completed,
                "running": running,
                "failed": failed,
                "cancelled": sum(1 for w in self.workflows.values() if w.status == WorkflowStatus.CANCELLED)
            }


# 预定义工作流模板
class WorkflowTemplates:
    """工作流模板"""
    
    @staticmethod
    def daily_report() -> List[Dict[str, Any]]:
        """日报生成工作流"""
        return [
            {
                "name": "数据分析",
                "agent_type": "data_analysis",
                "params": {"type": "sales_analysis", "params": {"date_range": "7d"}},
                "depends_on": []
            },
            {
                "name": "运营分析",
                "agent_type": "operation_analysis",
                "params": {"type": "daily_report", "params": {}},
                "depends_on": []
            },
            {
                "name": "生成报告内容",
                "agent_type": "content_generation",
                "params": {"type": "article", "params": {"article_type": "report"}},
                "depends_on": ["数据分析", "运营分析"]
            }
        ]
    
    @staticmethod
    def customer_issue() -> List[Dict[str, Any]]:
        """客户问题处理工作流"""
        return [
            {
                "name": "客服处理",
                "agent_type": "customer_service",
                "params": {"type": "inquiry", "params": {}},
                "depends_on": []
            },
            {
                "name": "问题分析",
                "agent_type": "data_analysis",
                "params": {"type": "user_analysis", "params": {}},
                "depends_on": []
            }
        ]
    
    @staticmethod
    def content_publish() -> List[Dict[str, Any]]:
        """内容发布工作流"""
        return [
            {
                "name": "生成内容",
                "agent_type": "content_generation",
                "params": {"type": "social_post", "params": {}},
                "depends_on": []
            },
            {
                "name": "效果分析",
                "agent_type": "operation_analysis",
                "params": {"type": "performance", "params": {}},
                "depends_on": []
            }
        ]


# 全局工作流引擎
workflow_engine = WorkflowEngine()