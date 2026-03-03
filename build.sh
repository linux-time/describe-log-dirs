#!/bin/bash

# 编译脚本 - 用于编译 Go 二进制文件

set -e

# 颜色输出
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${BLUE}=== Describe Log Dirs 编译脚本 ===${NC}\n"

# 检查 Go 是否安装
if ! command -v go &> /dev/null; then
    echo -e "${RED}错误：未找到 Go，请先安装 Go${NC}"
    exit 1
fi

go_version=$(go version | awk '{print $3}' | sed 's/go//')
echo -e "${GREEN}✓ Go 版本: $go_version${NC}"

# 检查依赖库
echo -e "\n${BLUE}检查系统依赖...${NC}"

os_type=$(uname -s)
case $os_type in
    Darwin)
        # macOS
        if ! command -v brew &> /dev/null; then
            echo -e "${RED}错误：未找到 brew，请先安装 Homebrew${NC}"
            exit 1
        fi
        
        if ! brew list librdkafka &>/dev/null; then
            echo -e "${BLUE}安装 librdkafka...${NC}"
            brew install librdkafka pkg-config
        fi
        echo -e "${GREEN}✓ librdkafka 已安装${NC}"
        ;;
    Linux)
        # Linux
        if command -v apt-get &> /dev/null; then
            # Ubuntu/Debian
            if ! dpkg -l | grep -q librdkafka-dev; then
                echo -e "${BLUE}安装依赖...${NC}"
                sudo apt-get update
                sudo apt-get install -y librdkafka-dev pkg-config
            fi
        elif command -v yum &> /dev/null; then
            # CentOS/RHEL
            if ! rpm -q librdkafka-devel &>/dev/null; then
                echo -e "${BLUE}安装依赖...${NC}"
                sudo yum install -y librdkafka-devel pkgconfig
            fi
        else
            echo -e "${RED}不支持的 Linux 发行版${NC}"
            exit 1
        fi
        echo -e "${GREEN}✓ librdkafka 已安装${NC}"
        ;;
    *)
        echo -e "${RED}不支持的操作系统: $os_type${NC}"
        exit 1
        ;;
esac

# 下载 Go 依赖
echo -e "\n${BLUE}下载 Go 依赖...${NC}"
go mod tidy
echo -e "${GREEN}✓ 依赖下载完成${NC}"

# 编译
echo -e "\n${BLUE}编译二进制文件...${NC}"
output_name="describe-log-dirs"
if [[ "$OSTYPE" == "msys" || "$OSTYPE" == "cygwin" ]]; then
    output_name="describe-log-dirs.exe"
fi

go build -v -o "$output_name"

if [ -f "$output_name" ]; then
    file_size=$(ls -lh "$output_name" | awk '{print $5}')
    echo -e "${GREEN}✓ 编译成功: $output_name ($file_size)${NC}"
    
    # 让二进制文件可执行
    chmod +x "$output_name"
    
    echo -e "\n${GREEN}=== 编译完成 ===${NC}"
    echo -e "用法: ./$output_name -brokers localhost:9092"
    echo -e "帮助: ./$output_name -h"
else
    echo -e "${RED}✗ 编译失败${NC}"
    exit 1
fi
