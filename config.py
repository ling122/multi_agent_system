"""
多Agent协同运营自动化系统 - 配置文件
"""
import os
from pathlib import Path

# 项目根目录
BASE_DIR = Path(__file__).parent

# Redis配置
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")

# 消息队列配置
MESSAGE_QUEUE_NAME = "agent_tasks"
RESULT_QUEUE_NAME = "agent_results"

# Agent配置
AGENT_CONFIGS = {
    "data_analysis": {
        "name": "数据分析Agent",
        "description": "负责数据收集、统计和分析",
        "max_workers": 3,
        "timeout": 300
    },
    "content_generation": {
        "name": "内容生成Agent",
        "description": "负责生成营销内容、文章、文案",
        "max_workers": 2,
        "timeout": 180
    },
    "customer_service": {
        "name": "客服Agent",
        "description": "处理用户咨询和常见问题",
        "max_workers": 5,
        "timeout": 60
    },
    "operation_analysis": {
        "name": "运营分析Agent",
        "description": "分析运营数据，提供决策建议",
        "max_workers": 2,
        "timeout": 600
    }
}

# 工作流配置
WORKFLOW_CONFIGS = {
    "daily_report": {
        "name": "日报生成工作流",
        "steps": ["data_analysis", "operation_analysis", "content_generation"],
        "schedule": "0 8 * * *"  # 每天8点执行
    },
    "customer_issue": {
        "name": "客户问题处理工作流",
        "steps": ["customer_service", "data_analysis"],
        "trigger": "event"  # 事件触发
    },
    "content_publish": {
        "name": "内容发布工作流",
        "steps": ["content_generation", "operation_analysis"],
        "schedule": "0 9,12,18 * * *"  # 每天9点、12点、18点执行
    }
}

# API配置
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))
API_DEBUG = os.getenv("API_DEBUG", "true").lower() == "true"

# 日志配置
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_FILE = BASE_DIR / "logs" / "agent_system.log"

# 数据库配置（可选，使用SQLite）
DATABASE_PATH = BASE_DIR / "data" / "agent_system.db"

# 任务配置
TASK_RETRY_TIMES = 3
TASK_RETRY_DELAY = 5  # 秒
TASK_RESULT_EXPIRE = 3600  # 秒