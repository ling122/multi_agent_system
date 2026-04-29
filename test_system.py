"""
多Agent协同运营自动化系统 - 测试代码
"""
import asyncio
import sys
import io
from pathlib import Path

# 解决 Windows 控制台 GBK 编码无法打印 emoji 等 Unicode 字符的问题
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

# 添加项目根目录到路径
project_root = str(Path(__file__).parent.parent)
if project_root not in sys.path:
    sys.path.insert(0, project_root)

# 确保当前工作目录的父目录也在路径中（支持从包目录内执行 -m 模式）
cwd_parent = str(Path.cwd().parent)
if cwd_parent not in sys.path:
    sys.path.insert(0, cwd_parent)

from multi_agent_system.agent_base import agent_registry, Task
from multi_agent_system.message_queue import message_queue
from multi_agent_system.workflow_engine import workflow_engine
from multi_agent_system.scheduler import task_scheduler, ScheduleType
from multi_agent_system.agents import (
    DataAnalysisAgent,
    ContentGenerationAgent,
    CustomerServiceAgent,
    OperationAnalysisAgent
)


async def test_data_analysis_agent():
    """测试数据分析Agent"""
    print("\n" + "=" * 50)
    print("测试数据分析Agent")
    print("=" * 50)
    
    agent = DataAnalysisAgent(message_queue)
    await agent_registry.register(agent)
    await agent.start()
    
    # 测试销售分析
    task = Task(
        name="销售数据分析",
        agent_type="data_analysis",
        payload={"type": "sales_analysis", "params": {"date_range": "7d"}}
    )
    
    result = await agent.execute_task(task)
    print(f"任务ID: {result.task_id}")
    print(f"成功: {result.success}")
    print(f"数据: {result.data}")
    
    # 测试实时数据
    task2 = Task(
        name="实时数据",
        agent_type="data_analysis",
        payload={"type": "realtime", "params": {}}
    )
    
    result2 = await agent.execute_task(task2)
    print(f"\n实时数据任务:")
    print(f"成功: {result2.success}")
    print(f"数据: {result2.data}")
    
    await agent.stop()
    print("\n数据分析Agent测试完成")


async def test_content_generation_agent():
    """测试内容生成Agent"""
    print("\n" + "=" * 50)
    print("测试内容生成Agent")
    print("=" * 50)
    
    agent = ContentGenerationAgent(message_queue)
    await agent_registry.register(agent)
    await agent.start()
    
    # 测试产品公告
    task = Task(
        name="产品公告生成",
        agent_type="content_generation",
        payload={
            "type": "product_announcement",
            "params": {
                "product_name": "智能手环Pro",
                "features": ["心率监测", "睡眠分析", "防水设计"],
                "audience": "运动爱好者"
            }
        }
    )
    
    result = await agent.execute_task(task)
    print(f"成功: {result.success}")
    print(f"标题: {result.data.get('title')}")
    print(f"内容: {result.data.get('content')[:200]}...")
    
    # 测试社交媒体帖子
    task2 = Task(
        name="社交帖子生成",
        agent_type="content_generation",
        payload={
            "type": "social_post",
            "params": {
                "platform": "wechat",
                "topic": "好物推荐",
                "tone": "friendly",
                "product": "智能手环"
            }
        }
    )
    
    result2 = await agent.execute_task(task2)
    print(f"\n社交帖子:")
    print(f"成功: {result2.success}")
    print(f"内容: {result2.data.get('content')}")
    
    await agent.stop()
    print("\n内容生成Agent测试完成")


async def test_customer_service_agent():
    """测试客服Agent"""
    print("\n" + "=" * 50)
    print("测试客服Agent")
    print("=" * 50)
    
    agent = CustomerServiceAgent(message_queue)
    await agent_registry.register(agent)
    await agent.start()
    
    # 测试咨询处理
    task = Task(
        name="订单咨询",
        agent_type="customer_service",
        payload={
            "type": "inquiry",
            "params": {
                "category": "order",
                "question": "我想查询我的订单状态"
            }
        }
    )
    
    result = await agent.execute_task(task)
    print(f"成功: {result.success}")
    print(f"问题: {result.data.get('question')}")
    print(f"回答: {result.data.get('answer')}")
    print(f"情感: {result.data.get('sentiment')}")
    
    # 测试投诉处理
    task2 = Task(
        name="客户投诉",
        agent_type="customer_service",
        payload={
            "type": "complaint",
            "params": {
                "complaint_type": "product",
                "description": "产品质量太差了，非常不满意！",
                "user_id": "U001"
            }
        }
    )
    
    result2 = await agent.execute_task(task2)
    print(f"\n投诉处理:")
    print(f"成功: {result2.success}")
    print(f"回复: {result2.data.get('response')}")
    print(f"工单ID: {result2.data.get('ticket_id')}")
    print(f"是否升级: {result2.data.get('escalate')}")
    
    await agent.stop()
    print("\n客服Agent测试完成")


async def test_operation_analysis_agent():
    """测试运营分析Agent"""
    print("\n" + "=" * 50)
    print("测试运营分析Agent")
    print("=" * 50)
    
    agent = OperationAnalysisAgent(message_queue)
    await agent_registry.register(agent)
    await agent.start()
    
    # 测试日报生成
    task = Task(
        name="运营日报",
        agent_type="operation_analysis",
        payload={"type": "daily_report", "params": {}}
    )
    
    result = await agent.execute_task(task)
    print(f"成功: {result.success}")
    print(f"日期: {result.data.get('date')}")
    print(f"销售额: {result.data.get('metrics', {}).get('sales', {}).get('total')}")
    print(f"亮点: {result.data.get('highlights')}")
    print(f"问题: {result.data.get('issues')}")
    
    # 测试告警检查
    task2 = Task(
        name="系统告警",
        agent_type="operation_analysis",
        payload={"type": "alert", "params": {}}
    )
    
    result2 = await agent.execute_task(task2)
    print(f"\n告警检查:")
    print(f"成功: {result2.success}")
    print(f"告警数量: {result2.data.get('alert_count')}")
    print(f"告警详情: {result2.data.get('alerts')}")
    
    await agent.stop()
    print("\n运营分析Agent测试完成")


async def test_workflow():
    """测试工作流"""
    print("\n" + "=" * 50)
    print("测试工作流")
    print("=" * 50)
    
    # 先注册Agent
    agents = [
        DataAnalysisAgent(message_queue),
        ContentGenerationAgent(message_queue),
        OperationAnalysisAgent(message_queue)
    ]
    for agent in agents:
        await agent_registry.register(agent)
        await agent.start()
    
    # 创建工作流
    workflow = await workflow_engine.create_workflow(
        name="测试工作流",
        description="测试多Agent协同",
        steps=[
            {
                "name": "数据分析",
                "agent_type": "data_analysis",
                "params": {"type": "sales_analysis", "params": {"date_range": "7d"}}
            },
            {
                "name": "运营分析",
                "agent_type": "operation_analysis",
                "params": {"type": "daily_report", "params": {}}
            },
            {
                "name": "生成报告",
                "agent_type": "content_generation",
                "params": {"type": "article", "params": {"article_type": "report"}}
            }
        ]
    )
    
    print(f"工作流ID: {workflow.id}")
    print(f"工作流名称: {workflow.name}")
    print(f"步骤数量: {len(workflow.steps)}")
    
    # 执行工作流
    result = await workflow_engine.execute_workflow(workflow.id)
    print(f"\n工作流状态: {result.get('status')}")
    print(f"工作流完成")
    
    print("\n工作流测试完成")


async def test_scheduler():
    """测试调度器"""
    print("\n" + "=" * 50)
    print("测试调度器")
    print("=" * 50)
    
    # 先注册Agent
    agent = DataAnalysisAgent(message_queue)
    await agent_registry.register(agent)
    await agent.start()
    
    # 添加定时任务
    job = await task_scheduler.add_job(
        name="测试定时任务",
        agent_type="data_analysis",
        task_params={"type": "realtime", "params": {}},
        schedule_type=ScheduleType.MANUAL,
        description="测试用定时任务"
    )
    
    print(f"任务ID: {job.id}")
    print(f"任务名称: {job.name}")
    print(f"调度类型: {job.schedule_type}")
    
    # 立即执行
    await task_scheduler.run_job_now(job.id)
    print("任务已触发执行")
    
    # 获取统计
    stats = await task_scheduler.get_stats()
    print(f"\n调度器统计: {stats}")
    
    print("\n调度器测试完成")


async def test_message_queue():
    """测试消息队列"""
    print("\n" + "=" * 50)
    print("测试消息队列")
    print("=" * 50)
    
    # 测试入队
    task_data = {
        "id": "test_task_001",
        "name": "测试任务",
        "agent_type": "data_analysis",
        "payload": {"type": "test"}
    }
    
    await message_queue.enqueue(task_data, priority=8)
    print("任务已入队")
    
    # 测试出队
    message = await message_queue.dequeue()
    print(f"任务出队: {message.task_id}")
    
    # 设置结果
    await message_queue.set_result(message.task_id, {"status": "success", "data": "test"})
    
    # 获取结果
    result = await message_queue.get_result(message.task_id)
    print(f"任务结果: {result}")
    
    # 获取统计
    stats = await message_queue.get_stats()
    print(f"队列统计: {stats}")
    
    print("\n消息队列测试完成")


async def run_all_tests():
    """运行所有测试"""
    print("\n" + "=" * 60)
    print("多Agent协同运营自动化系统 - 测试套件")
    print("=" * 60)
    
    try:
        # 测试消息队列
        await test_message_queue()
        
        # 测试各个Agent
        await test_data_analysis_agent()
        await test_content_generation_agent()
        await test_customer_service_agent()
        await test_operation_analysis_agent()
        
        # 测试工作流
        await test_workflow()
        
        # 测试调度器
        await test_scheduler()
        
        print("\n" + "=" * 60)
        print("所有测试完成！")
        print("=" * 60)
        
    except Exception as e:
        print(f"\n测试失败: {str(e)}")
        import traceback
        traceback.print_exc()
    finally:
        # 清理
        await task_scheduler.stop()
        agents = await agent_registry.get_all_agents()
        for agent in agents:
            await agent.stop()


if __name__ == "__main__":
    asyncio.run(run_all_tests())