// CartMQ Server - 高性能消息队列服务端入口
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	cartmq "github.com/zrurf/cart_mq"
)

var (
	configPath  = flag.String("config", "", "配置文件路径")
	showVersion = flag.Bool("version", false, "显示版本信息")
)

const version = "0.1.0"

func main() {
	flag.Parse()

	if *showVersion {
		fmt.Printf("CartMQ Server v%s\n", version)
		fmt.Printf("Go version: %s\n", runtime.Version())
		return
	}

	// 加载配置
	cfg := loadConfig(*configPath)

	// 验证配置
	if err := cfg.Validate(); err != nil {
		log.Fatalf("[CartMQ] Invalid configuration: %v", err)
	}

	// 设置 GOMAXPROCS
	if cfg.MaxProcs > 0 {
		runtime.GOMAXPROCS(cfg.MaxProcs)
	}

	log.Printf("[CartMQ] Starting server v%s on %s", version, cfg.ListenAddr)
	log.Printf("[CartMQ] Data directory: %s", cfg.DataDir)
	log.Printf("[CartMQ] GOMAXPROCS: %d", runtime.GOMAXPROCS(0))

	// 创建 Broker
	broker, err := cartmq.NewBroker(cfg)
	if err != nil {
		log.Fatalf("[CartMQ] Failed to create broker: %v", err)
	}

	// 启动 Broker
	if err := broker.Start(); err != nil {
		log.Fatalf("[CartMQ] Failed to start broker: %v", err)
	}

	log.Printf("[CartMQ] Broker started successfully")

	// 等待信号
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)

	sig := <-sigCh
	log.Printf("[CartMQ] Received signal %v, shutting down...", sig)

	// 优雅停止
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	go func() {
		<-ctx.Done()
		log.Fatalf("[CartMQ] Shutdown timeout, force exit")
	}()

	if err := broker.Stop(); err != nil {
		log.Printf("[CartMQ] Error during shutdown: %v", err)
	}

	log.Printf("[CartMQ] Server stopped")
}

func loadConfig(path string) *cartmq.Config {
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			log.Printf("[CartMQ] Failed to read config file %s: %v, using defaults", path, err)
			return cartmq.DefaultConfig()
		}

		cfg := cartmq.DefaultConfig()
		if err := json.Unmarshal(data, cfg); err != nil {
			log.Printf("[CartMQ] Failed to parse config: %v, using defaults", err)
			return cartmq.DefaultConfig()
		}

		return cfg
	}

	return cartmq.DefaultConfig()
}
