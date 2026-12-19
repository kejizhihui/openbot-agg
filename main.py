#openbot/main.py
"""OpenBot 启动入口（main.py 只负责调用bootstrap，所有启动编排都在 bootstrap 层）"""
from bootstrap.launcher import run_bot

if __name__ == "__main__":
    run_bot()
