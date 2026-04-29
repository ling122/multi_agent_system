#!/usr/bin/env python
"""
多Agent协同运营自动化系统 - 入口脚本
"""
import sys
import os
import asyncio

# 将项目根目录的父目录加入 sys.path，支持 -m 模式
project_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(project_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

if __name__ == "__main__":
    from multi_agent_system.test_system import run_all_tests
    asyncio.run(run_all_tests())
