"""
多Agent协同运营自动化系统
"""

__version__ = "1.0.0"
__author__ = "Multi-Agent Team"

from .agent_base import AgentBase, AgentStatus, Task, TaskResult
from .message_queue import MessageQueue
from .workflow_engine import WorkflowEngine, Workflow
from .scheduler import TaskScheduler

__all__ = [
    "AgentBase",
    "AgentStatus", 
    "Task",
    "TaskResult",
    "MessageQueue",
    "WorkflowEngine",
    "Workflow",
    "TaskScheduler"
]