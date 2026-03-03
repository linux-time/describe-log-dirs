# Describe Log Dirs - Kafka 日志目录查询工具

这是一个独立的 Go 程序，用于查询 Kafka broker 的日志目录信息。
由于confluent-kafka-python还未实现describe_log_dirs方法，不得不从golang版本中将其提取出来。

## 功能

- 查询单个或多个 Kafka broker 的日志目录
- 显示每个分区的日志大小
- JSON 格式输出，便于集成和解析

## 编译

### 前置条件

- Go 1.21 或更高版本
- librdkafka 开发库（confluent-kafka-go 依赖）

### macOS

```bash
# 安装依赖
brew install librdkafka pkg-config

# 下载依赖
go mod download

# 编译
go build -o describe-log-dirs
```

### Linux

```bash
# Ubuntu/Debian
sudo apt-get install librdkafka-dev pkg-config

# CentOS/RHEL
sudo yum install librdkafka-devel pkgconfig

# 编译
go build -o describe-log-dirs
```

## 使用

### 查询所有 broker 的日志目录

```bash
./describe-log-dirs -brokers localhost:9092
```

### 查询特定 broker 的日志目录

```bash
./describe-log-dirs -brokers localhost:9092 -broker 0
```

### 指定超时时间

```bash
./describe-log-dirs -brokers localhost:9092,localhost:9093 -timeout 15s
```

## 输出格式

JSON 格式，包含以下信息：

```json
[
  {
    "broker": 0,
    "log_dirs": {
      "/var/kafka/logs": {
        "partitions": {
          "0": {"size": 1024000},
          "1": {"size": 2048000}
        }
      }
    }
  }
]
```

## Python 集成示例

```python
import subprocess
import json

def describe_log_dirs(brokers, broker_id=None, timeout=10):
    cmd = ['./describe-log-dirs', '-brokers', brokers]
    
    if broker_id is not None:
        cmd.extend(['-broker', str(broker_id)])
    
    cmd.extend(['-timeout', f'{timeout}s'])
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise Exception(f"命令执行失败: {result.stderr}")
    
    return json.loads(result.stdout)

# 使用示例
log_dirs = describe_log_dirs('localhost:9092')
print(log_dirs)
```
