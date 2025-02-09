package config

import (
	"fmt"
	"log"
	"time"

	"github.com/spf13/viper"
)

// type Config struct {
// 	Server   ServerConfig   `mapstructure:"server"`
// 	Callback CallbackConfig `mapstructure:"callback"`
// 	Monitor  MonitorConfig  `mapstructure:"monitor"`
// }

// type ServerConfig struct {
// 	HTTPPort int    `mapstructure:"httpPort"`
// 	TCPPort  int    `mapstructure:"tcpPort"`
// 	Host     string `mapstructure:"host"`
// }

// type CallbackConfig struct {
// 	Enable          bool          `mapstructure:"enable"`
// 	StatusCallback  string        `mapstructure:"statusCallback"`
// 	Timeout         time.Duration `mapstructure:"timeout"`
// 	DefaultInterval int           `mapstructure:"defaultInterval"`
// 	MaxInterval     int           `mapstructure:"maxInterval"`
// 	MinInterval     int           `mapstructure:"minInterval"`
// 	RetryCount      int           `mapstructure:"retryCount"`
// 	RetryInterval   time.Duration `mapstructure:"retryInterval"`
// }

// type MonitorConfig struct {
// 	Enable bool `mapstructure:"enable"`
// }

type Config struct {
	Server struct {
		HTTPPort int    `mapstructure:"httpPort"`
		TCPPort  int    `mapstructure:"tcpPort"`
		Host     string `mapstructure:"host"`
	} `mapstructure:"server"`

	Callback struct {
		Enable          bool          `mapstructure:"enable"`
		StatusCallback  string        `mapstructure:"statusCallback"`
		Timeout         time.Duration `mapstructure:"timeout"`
		DefaultInterval int           `mapstructure:"defaultInterval"`
		MaxInterval     int           `mapstructure:"maxInterval"`
		MinInterval     int           `mapstructure:"minInterval"`
		RetryCount      int           `mapstructure:"retryCount"`
		RetryInterval   time.Duration `mapstructure:"retryInterval"`
	} `mapstructure:"callback"`

	Monitor struct {
		Enable bool `mapstructure:"enable"`
	} `mapstructure:"monitor"`
}

var Global *Config // 全局配置变量

func init() {
	var err error
	Global, err = LoadConfig(".")
	if err != nil {

		log.Fatalf("Failed to load config: %v", err)
	}
}

// LoadConfig 加载配置
func LoadConfig(configPath string) (*Config, error) {
	v := viper.New()

	// 设置默认值
	v.SetDefault("server.httpPort", 6602)
	v.SetDefault("server.tcpPort", 6600)
	v.SetDefault("server.host", "0.0.0.0")
	v.SetDefault("callback.enable", true)
	v.SetDefault("callback.statusCallback", "http://localhost:9000/v2/callback")
	v.SetDefault("callback.timeout", "10s")
	v.SetDefault("callback.defaultInterval", 30)
	v.SetDefault("callback.maxInterval", 300)
	v.SetDefault("callback.minInterval", 5)
	v.SetDefault("callback.retryCount", 3)
	v.SetDefault("callback.retryInterval", "2s")
	v.SetDefault("monitor.enable", true)

	// 设置配置文件信息
	v.SetConfigName("config")
	v.SetConfigType("yaml")
	v.AddConfigPath(configPath)
	v.AddConfigPath(".")
	v.AddConfigPath("./config")

	// 读取配置文件
	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			// 配置文件未找到，使用默认值
			fmt.Println("⚠️ Config file not found, using defaults")
		} else {
			return nil, fmt.Errorf("read config: %w", err)
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	return &cfg, nil
}
