# -*- coding: utf-8 -*-
"""
配置相关接口
"""
import os
import json
import logging

from core.database import BASE_DIR

logger = logging.getLogger(__name__)

CONFIG_DIR = os.path.join(BASE_DIR, "config")


def get_promote_config():
    """获取推广配置"""
    try:
        config_path = os.path.join(CONFIG_DIR, "promote.json")
        if not os.path.exists(config_path):
            return {"error": "配置文件不存在"}

        with open(config_path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"获取推广配置失败: {e}")
        return {"error": str(e)}


def get_gfiles_config():
    """获取 gfiles 配置"""
    try:
        config_path = os.path.join(CONFIG_DIR, "gfiles.json")
        if not os.path.exists(config_path):
            return {"error": "配置文件不存在"}

        with open(config_path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"获取 gfiles 配置失败: {e}")
        return {"error": str(e)}
