"""
多Agent协同运营自动化系统 - 消息队列
"""
import asyncio
import json
import logging
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import uuid
import heapq
from collections import defaultdict

logger = logging.getLogger(__name__)


class QueuePriority(Enum):
    """队列优先级"""
    LOW = 1
    NORMAL = 5
    HIGH = 8
    URGENT = 10


@dataclass
class QueueMessage:
    """队列消息"""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    task_id: str = ""
    agent_type: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    priority: int = QueuePriority.NORMAL.value
    created_at: datetime = field(default_factory=datetime.now)
    retry_count: int = 0
    max_retries: int = 3
    expire_time: Optional[datetime] = None
    
    def __lt__(self, other):
        """用于优先级队列比较"""
        if self.priority != other.priority:
            return self.priority > other.priority  # 优先级高的在前
        return self.created_at < other.created_at  # 早创建的在前
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "task_id": self.task_id,
            "agent_type": self.agent_type,
            "payload": self.payload,
            "priority": self.priority,
            "created_at": self.created_at.isoformat(),
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "expire_time": self.expire_time.isoformat() if self.expire_time else None
        }


class MessageQueue:
    """消息队列"""
    
    def __init__(self, name: str = "default", max_size: int = 10000):
        self.name = name
        self.max_size = max_size
        
        # 优先级队列
        self._queue: List[QueueMessage] = []
        
        # 延迟队列（用于延迟任务）
        self._delay_queue: List[tuple] = []  # (expire_time, message)
        
        # 死信队列
        self._dead_letter: List[QueueMessage] = []
        
        # 任务结果存储
        self._results: Dict[str, Dict[str, Any]] = {}
        
        # 任务状态存储
        self._task_status: Dict[str, str] = {}
        
        # 回调函数
        self._callbacks: Dict[str, List[Callable]] = defaultdict(list)
        
        # 锁
        self._lock = asyncio.Lock()
        
        # 消费者任务
        self._consumers: Dict[str, asyncio.Task] = {}
        self._running = False
        
        logger.info(f"消息队列初始化: {name}")
    
    async def enqueue(
        self,
        task,
        priority: int = QueuePriority.NORMAL.value,
        delay: int = 0,
        max_retries: int = 3
    ) -> str:
        """
        入队
        
        Args:
            task: 任务对象或任务字典
            priority: 优先级
            delay: 延迟秒数
            max_retries: 最大重试次数
            
        Returns:
            str: 消息ID
        """
        async with self._lock:
            # 检查队列是否已满
            if len(self._queue) >= self.max_size:
                raise Exception(f"队列已满: {self.name}")
            
            # 创建消息
            if isinstance(task, dict):
                task_id = task.get("id", str(uuid.uuid4()))
                agent_type = task.get("agent_type", "")
                payload = task.get("payload", {})
            else:
                task_id = task.id
                agent_type = task.agent_type
                payload = task.payload
            
            message = QueueMessage(
                task_id=task_id,
                agent_type=agent_type,
                payload=payload,
                priority=priority,
                max_retries=max_retries
            )
            
            # 如果有延迟，则加入延迟队列
            if delay > 0:
                expire_time = datetime.now() + timedelta(seconds=delay)
                message.expire_time = expire_time
                heapq.heappush(self._delay_queue, (expire_time, message))
                logger.info(f"任务已加入延迟队列: {task_id}, 延迟 {delay} 秒")
            else:
                heapq.heappush(self._queue, message)
                logger.info(f"任务已入队: {task_id}, 优先级: {priority}")
            
            # 更新任务状态
            self._task_status[task_id] = "queued"
            
            return message.id
    
    async def dequeue(self, agent_type: Optional[str] = None) -> Optional[QueueMessage]:
        """
        出队
        
        Args:
            agent_type: 指定Agent类型，为None则获取任意任务
            
        Returns:
            QueueMessage: 消息，如果队列为空返回None
        """
        async with self._lock:
            # 先处理延迟队列
            await self._process_delay_queue()
            
            if not self._queue:
                return None
            
            # 查找匹配的任务
            while self._queue:
                message = heapq.heappop(self._queue)
                
                # 如果指定了agent_type，则过滤
                if agent_type and message.agent_type != agent_type:
                    # 放回队列
                    heapq.heappush(self._queue, message)
                    return None
                
                # 检查是否过期
                if message.expire_time and message.expire_time < datetime.now():
                    await self._handle_expired_message(message)
                    continue
                
                # 更新任务状态
                self._task_status[message.task_id] = "processing"
                
                logger.info(f"任务出队: {message.task_id}, Agent: {message.agent_type}")
                return message
            
            return None
    
    async def _process_delay_queue(self):
        """处理延迟队列"""
        now = datetime.now()
        
        while self._delay_queue:
            expire_time, message = self._delay_queue[0]
            
            if expire_time > now:
                break
            
            heapq.heappop(self._delay_queue)
            heapq.heappush(self._queue, message)
            logger.info(f"延迟任务进入就绪队列: {message.task_id}")
    
    async def _handle_expired_message(self, message: QueueMessage):
        """处理过期消息"""
        if message.retry_count < message.max_retries:
            # 重试
            message.retry_count += 1
            message.expire_time = datetime.now() + timedelta(seconds=5 * message.retry_count)
            heapq.heappush(self._delay_queue, (message.expire_time, message))
            logger.warning(f"任务重试: {message.task_id}, 重试次数: {message.retry_count}")
        else:
            # 加入死信队列
            self._dead_letter.append(message)
            logger.error(f"任务加入死信队列: {message.task_id}")
    
    async def get_result(self, task_id: str, timeout: float = 30.0) -> Optional[Dict[str, Any]]:
        """
        获取任务结果
        
        Args:
            task_id: 任务ID
            timeout: 超时时间（秒）
            
        Returns:
            任务结果字典
        """
        start_time = datetime.now()
        
        while (datetime.now() - start_time).total_seconds() < timeout:
            async with self._lock:
                if task_id in self._results:
                    result = self._results.pop(task_id)
                    self._task_status[task_id] = "completed"
                    return result
                
                if task_id in self._task_status:
                    status = self._task_status[task_id]
                    if status in ["failed", "cancelled"]:
                        return {
                            "task_id": task_id,
                            "success": False,
                            "error": f"任务{status}"
                        }
            
            await asyncio.sleep(0.1)
        
        return None
    
    async def set_result(self, task_id: str, result: Dict[str, Any]):
        """设置任务结果"""
        async with self._lock:
            self._results[task_id] = result
            self._task_status[task_id] = "completed"
            logger.info(f"任务结果已设置: {task_id}")
            
            # 触发回调
            if task_id in self._callbacks:
                for callback in self._callbacks[task_id]:
                    try:
                        await callback(result)
                    except Exception as e:
                        logger.error(f"回调执行失败: {e}")
    
    async def register_callback(self, task_id: str, callback: Callable):
        """注册回调函数"""
        async with self._lock:
            self._callbacks[task_id].append(callback)
    
    async def get_status(self, task_id: str) -> Optional[str]:
        """获取任务状态"""
        async with self._lock:
            return self._task_status.get(task_id)
    
    async def get_queue_size(self, agent_type: Optional[str] = None) -> int:
        """获取队列大小"""
        async with self._lock:
            if agent_type:
                return sum(1 for m in self._queue if m.agent_type == agent_type)
            return len(self._queue)
    
    async def get_stats(self) -> Dict[str, Any]:
        """获取队列统计"""
        async with self._lock:
            return {
                "name": self.name,
                "queue_size": len(self._queue),
                "delay_queue_size": len(self._delay_queue),
                "dead_letter_size": len(self._dead_letter),
                "results_size": len(self._results),
                "task_status": dict(self._task_status)
            }
    
    async def clear(self):
        """清空队列"""
        async with self._lock:
            self._queue.clear()
            self._delay_queue.clear()
            self._results.clear()
            self._task_status.clear()
            logger.info(f"队列已清空: {self.name}")


class PubSub:
    """发布订阅"""
    
    def __init__(self):
        self._subscribers: Dict[str, List[asyncio.Queue]] = defaultdict(list)
        self._lock = asyncio.Lock()
    
    async def subscribe(self, topic: str) -> asyncio.Queue:
        """订阅主题"""
        async with self._lock:
            queue = asyncio.Queue()
            self._subscribers[topic].append(queue)
            return queue
    
    async def unsubscribe(self, topic: str, queue: asyncio.Queue):
        """取消订阅"""
        async with self._lock:
            if topic in self._subscribers:
                self._subscribers[topic].remove(queue)
    
    async def publish(self, topic: str, message: Any):
        """发布消息"""
        async with self._lock:
            if topic in self._subscribers:
                for queue in self._subscribers[topic]:
                    await queue.put(message)
    
    async def get_subscriber_count(self, topic: str) -> int:
        """获取订阅者数量"""
        async with self._lock:
            return len(self._subscribers.get(topic, []))


# 全局消息队列
message_queue = MessageQueue()

# 全局发布订阅
pub_sub = PubSub()