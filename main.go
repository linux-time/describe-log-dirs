package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type LogDirInfo struct {
	Broker   int32                      `json:"broker"`
	LogDirs  map[string]TopicPartitions `json:"log_dirs"`
	Error    string                     `json:"error,omitempty"`
}

type TopicPartitions struct {
	Partitions map[int32]PartitionInfo `json:"partitions"`
	Error      string                  `json:"error,omitempty"`
}

type PartitionInfo struct {
	Size  int64  `json:"size"`
	Error string `json:"error,omitempty"`
}

func main() {
	// 命令行参数
	brokers := flag.String("brokers", "localhost:9092", "Kafka broker 地址，多个用逗号分隔")
	timeout := flag.Duration("timeout", 10*time.Second, "请求超时时间")
	brokerID := flag.Int("broker", -1, "特定 broker ID，-1 表示所有 broker")
	flag.Parse()

	if *brokers == "" {
		fmt.Fprintf(os.Stderr, "错误: brokers 不能为空\n")
		os.Exit(1)
	}

	// 创建 admin 客户端配置
	adminConfig := kafka.ConfigMap{
		"bootstrap.servers": *brokers,
	}

	// 创建 admin 客户端
	adminClient, err := kafka.NewAdminClient(&adminConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "创建 admin 客户端失败: %v\n", err)
		os.Exit(1)
	}
	defer adminClient.Close()

	// 创建上下文
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	// 准备请求
	var brokerList []int32
	if *brokerID == -1 {
		// 获取所有 broker
		metadata, err := adminClient.GetMetadata(nil, false, int(*timeout/time.Millisecond))
		if err != nil {
			fmt.Fprintf(os.Stderr, "获取 broker 列表失败: %v\n", err)
			os.Exit(1)
		}
		for _, broker := range metadata.Brokers {
			brokerList = append(brokerList, broker.ID)
		}
	} else {
		brokerList = append(brokerList, int32(*brokerID))
	}

	// 调用 DescribeLogDirs
	result, err := adminClient.DescribeLogDirs(ctx, brokerList)
	if err != nil {
		fmt.Fprintf(os.Stderr, "DescribeLogDirs 失败: %v\n", err)
		os.Exit(1)
	}

	// 处理多个 broker 的结果
	var output []LogDirInfo

	for brokerID, logDirsByBroker := range result.RequestResults {
		logDirInfo := LogDirInfo{
			Broker:  brokerID,
			LogDirs: make(map[string]TopicPartitions),
		}

		// 处理错误
		if logDirsByBroker.Error.Code() != kafka.ErrNoError {
			logDirInfo.Error = logDirsByBroker.Error.String()
			output = append(output, logDirInfo)
			continue
		}

		// 处理每个日志目录
		for logDir, topicPartitions := range logDirsByBroker.LogDirs {
			tp := TopicPartitions{
				Partitions: make(map[int32]PartitionInfo),
			}

			if topicPartitions.Error.Code() != kafka.ErrNoError {
				tp.Error = topicPartitions.Error.String()
				logDirInfo.LogDirs[logDir] = tp
				continue
			}

			// 处理每个 topic partition
			for _, partition := range topicPartitions.Partitions {
				partInfo := PartitionInfo{
					Size: partition.Size,
				}
				if partition.Error.Code() != kafka.ErrNoError {
					partInfo.Error = partition.Error.String()
				}
				tp.Partitions[partition.Partition] = partInfo
			}

			logDirInfo.LogDirs[logDir] = tp
		}

		output = append(output, logDirInfo)
	}

	// 输出 JSON 结果
	jsonOutput, err := json.MarshalIndent(output, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "JSON 序列化失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Println(string(jsonOutput))
}
