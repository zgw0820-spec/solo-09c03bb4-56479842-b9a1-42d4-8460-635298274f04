#!/usr/bin/env python3
"""子进程引导：在 -I 隔离模式下注入依赖路径后启动 quota.main。

`python -I` 会忽略 PYTHONPATH，故由本脚本（其所在目录仍在 sys.path 中）
显式插入应用包与第三方依赖目录，再以 __main__ 方式运行 quota.main。
"""
import runpy
import sys

sys.path.insert(0, "/workspace/.pydeps")
sys.path.insert(0, "/workspace/quota")

runpy.run_module("quota.main", run_name="__main__", alter_sys=True)
