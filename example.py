#!/usr/bin/env python3
"""
Python 集成示例
使用 describe-log-dirs 二进制文件查询 Kafka 日志目录

"""

import subprocess
import json
import os
from pathlib import Path
from typing import Optional, Dict, List, Any

class DescribeLogDirsClient:
    def __init__(self, binary_path: Optional[str] = None):
        """
        初始化客户端
        
        Args:
            binary_path: describe-log-dirs 二进制文件的路径，
                        如果为 None，则使用当前目录的二进制文件
        """
        if binary_path is None:
            # 使用脚本所在目录中的二进制文件
            binary_path = os.path.join(os.path.dirname(__file__), 'describe-log-dirs')
        
        self.binary_path = binary_path
        if not os.path.exists(binary_path):
            raise FileNotFoundError(f"二进制文件不存在: {binary_path}")
    
    def describe_log_dirs(
        self,
        brokers: str,
        broker_id: Optional[int] = None,
        timeout: int = 10
    ) -> List[Dict[str, Any]]:
        """
        查询 Kafka 日志目录
        
        Args:
            brokers: Kafka broker 地址，多个用逗号分隔 (e.g., "localhost:9092")
            broker_id: 特定 broker ID，None 表示查询所有 broker
            timeout: 请求超时时间（秒）
        
        Returns:
            解析后的 JSON 结果列表
        
        Raises:
            RuntimeError: 如果命令执行失败
        """
        cmd = [self.binary_path, '-brokers', brokers]
        
        if broker_id is not None:
            cmd.extend(['-broker', str(broker_id)])
        
        cmd.extend(['-timeout', f'{timeout}s'])
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout + 5  # 给进程额外 5 秒的时间
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"命令执行超时（{timeout}秒）")
        
        if result.returncode != 0:
            raise RuntimeError(f"命令执行失败: {result.stderr}")
        
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as e:
            raise RuntimeError(f"解析 JSON 失败: {e}\n输出: {result.stdout}")
    
    def get_partition_sizes(
        self,
        brokers: str,
        broker_id: Optional[int] = None
    ) -> Dict[str, Dict[int, Dict[str, int]]]:
        """
        获取所有分区的大小信息
        
        Args:
            brokers: Kafka broker 地址
            broker_id: 特定 broker ID
        
        Returns:
            格式: {log_dir: {partition_id: {size: bytes}}}
        """
        result = self.describe_log_dirs(brokers, broker_id)
        
        partitions = {}
        for broker_info in result:
            for log_dir, log_dir_data in broker_info.get('log_dirs', {}).items():
                if 'error' not in log_dir_data or log_dir_data['error'] is None:
                    partitions[log_dir] = log_dir_data.get('partitions', {})
        
        return partitions
    
    def get_total_size(
        self,
        brokers: str,
        broker_id: Optional[int] = None
    ) -> int:
        """
        获取所有日志的总大小（字节）
        
        Args:
            brokers: Kafka broker 地址
            broker_id: 特定 broker ID
        
        Returns:
            总大小（字节）
        """
        partitions = self.get_partition_sizes(brokers, broker_id)
        
        total_size = 0
        for log_dir_data in partitions.values():
            for partition_data in log_dir_data.values():
                if isinstance(partition_data, dict) and 'size' in partition_data:
                    total_size += partition_data['size']
        
        return total_size
    
    def format_size(self, bytes_size: int) -> str:
        """
        将字节大小格式化为可读的单位
        """
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if bytes_size < 1024:
                return f"{bytes_size:.2f} {unit}"
            bytes_size /= 1024
        return f"{bytes_size:.2f} PB"


def main():
    """示例使用"""
    import sys
    
    try:
        # 创建客户端
        client = DescribeLogDirsClient()
        
        # 示例 1: 查询所有 broker 的日志目录
        print("=" * 60)
        print("查询所有 broker 的日志目录")
        print("=" * 60)
        result = client.describe_log_dirs('localhost:9092')
        print(json.dumps(result, indent=2, ensure_ascii=False))
        
        # 示例 2: 查询特定 broker
        print("\n" + "=" * 60)
        print("查询 broker 0 的日志目录")
        print("=" * 60)
        result = client.describe_log_dirs('localhost:9092', broker_id=0)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        
        # 示例 3: 获取总大小
        print("\n" + "=" * 60)
        print("日志总大小统计")
        print("=" * 60)
        total_size = client.get_total_size('localhost:9092')
        print(f"总大小: {client.format_size(total_size)}")
        
    except Exception as e:
        print(f"错误: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
