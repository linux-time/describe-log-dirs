"""
Kafka 日志目录查询集成模块
用于在 Flask 应用中调用 describe-log-dirs 二进制文件
"""

import subprocess
import json
import os
from typing import Optional, Dict, List, Any
from flask import jsonify


class KafkaLogDirsManager:
    """Kafka 日志目录管理器"""
    
    def __init__(self, binary_path: Optional[str] = None):
        """
        初始化管理器
        
        Args:
            binary_path: describe-log-dirs 二进制文件的路径
        """
        if binary_path is None:
            # 默认在项目根目录或相对路径
            binary_path = os.path.join(
                os.path.dirname(__file__),
                '..',
                'describe-log-dirs',
                'describe-log-dirs'
            )
        
        self.binary_path = binary_path
    
    def check_binary(self) -> bool:
        """检查二进制文件是否存在"""
        return os.path.exists(self.binary_path) and os.access(self.binary_path, os.X_OK)
    
    def describe_log_dirs(
        self,
        brokers: str,
        broker_id: Optional[int] = None,
        timeout: int = 10
    ) -> Dict[str, Any]:
        """
        查询 Kafka 日志目录
        
        Args:
            brokers: Broker 地址
            broker_id: 特定 broker ID
            timeout: 超时时间（秒）
        
        Returns:
            包含日志目录信息的字典
        """
        if not self.check_binary():
            raise FileNotFoundError(f"二进制文件不存在或不可执行: {self.binary_path}")
        
        cmd = [self.binary_path, '-brokers', brokers]
        
        if broker_id is not None:
            cmd.extend(['-broker', str(broker_id)])
        
        cmd.extend(['-timeout', f'{timeout}s'])
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout + 5
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"命令执行超时")
        
        if result.returncode != 0:
            raise RuntimeError(f"执行失败: {result.stderr}")
        
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError:
            raise RuntimeError(f"解析结果失败")


# 使用示例（在 Flask 应用中）
# 在 views.py 或相关文件中：

from flask import Blueprint, request, jsonify

# example_bp = Blueprint('kafka', __name__, url_prefix='/api/kafka')
# log_dirs_manager = KafkaLogDirsManager()

# @example_bp.route('/log-dirs', methods=['GET'])
# def get_log_dirs():
#     """获取 Kafka 日志目录信息"""
#     brokers = request.args.get('brokers', 'localhost:9092')
#     broker_id = request.args.get('broker_id', type=int, default=None)
#     
#     try:
#         result = log_dirs_manager.describe_log_dirs(brokers, broker_id)
#         return jsonify({'code': 0, 'data': result})
#     except Exception as e:
#         return jsonify({'code': 1, 'message': str(e)}), 400
