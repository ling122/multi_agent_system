"""
多Agent协同运营自动化系统 - 主程序入口
"""
import asyncio
import logging
import sys
from pathlib import Path

# 添加项目根目录到路径，支持直接 python main.py 运行
_project_root = str(Path(__file__).parent.parent)
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

from multi_agent_system.config import API_HOST, API_PORT, API_DEBUG
from multi_agent_system.agent_base import agent_registry
from multi_agent_system.message_queue import message_queue
from multi_agent_system.workflow_engine import workflow_engine
from multi_agent_system.scheduler import task_scheduler
from multi_agent_system.agents import (
    DataAnalysisAgent,
    ContentGenerationAgent,
    CustomerServiceAgent,
    OperationAnalysisAgent
)
from multi_agent_system.api import app, set_dependencies


def setup_logging():
    """配置日志"""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler('logs/agent_system.log', encoding='utf-8')
        ]
    )


async def initialize_agents():
    """初始化所有Agent"""
    logging.info("开始初始化Agent...")
    
    # 创建并注册各个Agent
    agents = [
        DataAnalysisAgent(message_queue),
        ContentGenerationAgent(message_queue),
        CustomerServiceAgent(message_queue),
        OperationAnalysisAgent(message_queue)
    ]
    
    for agent in agents:
        await agent_registry.register(agent)
        await agent.start()
    
    logging.info(f"已初始化 {len(agents)} 个Agent")
    return agents


async def initialize_system():
    """初始化系统"""
    logging.info("系统初始化中...")
    
    # 初始化Agent
    await initialize_agents()
    
    # 设置API依赖
    set_dependencies(agent_registry, workflow_engine, task_scheduler, message_queue)
    
    # 启动调度器
    await task_scheduler.start()
    
    logging.info("系统初始化完成")


async def shutdown_system():
    """关闭系统"""
    logging.info("系统关闭中...")
    
    # 停止所有Agent
    agents = await agent_registry.get_all_agents()
    for agent in agents:
        await agent.stop()
    
    # 停止调度器
    await task_scheduler.stop()
    
    logging.info("系统已关闭")


def run_api():
    """运行API服务"""
    # 创建事件循环并初始化系统
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(initialize_system())

    # 运行uvicorn
    import uvicorn
    uvicorn.run(
        app,
        host=API_HOST,
        port=API_PORT,
        log_level="info"
    )


def main():
    """主函数"""
    # 配置日志
    setup_logging()

    logging.info("=" * 50)
    logging.info("多Agent协同运营自动化系统启动")
    logging.info("=" * 50)

    # 初始化并运行
    try:
        # 使用uvicorn运行FastAPI应用
        from multiprocessing import Process

        # 启动API服务
        api_process = Process(target=run_api)
        api_process.start()

        logging.info(f"API服务已启动: http://{API_HOST}:{API_PORT}")
        logging.info(f"API文档: http://{API_HOST}:{API_PORT}/docs")

        # 等待进程
        api_process.join()

    except KeyboardInterrupt:
        logging.info("收到中断信号，系统关闭...")
    except Exception as e:
        logging.error(f"系统运行错误: {str(e)}")
    finally:
        # 关闭系统
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(shutdown_system())


if __name__ == "__main__":
    main()