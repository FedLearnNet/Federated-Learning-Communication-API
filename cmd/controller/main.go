package main

import (
	"fc_controller/pkg/controller"
	"fc_controller/pkg/controller/flower"
	"fc_controller/pkg/controller/relaycomm"
	"fc_controller/pkg/shared/logger"
	"fc_controller/pkg/shared/util"
	"fmt"
	"github.com/jessevdk/go-flags"
	"os"
	"os/signal"
	"syscall"
)

const MAIN string = "MAIN"
const CONFIG_FILE string = "config.yml"

type Config struct {
	Manager struct {
		FLRunManagerPort int `yaml:"flrunmanagerport" long:"flrunmanagerport" env:"FL_RUN_MANAGER_PORT"`
		// Host the orchestration API binds to, e.g. the controller's name on the Learning API's network, so the
		// tools whose networks the controller joins cannot reach it. Empty: all interfaces.
		FLRunManagerHost     string `yaml:"flrunmanagerhost" long:"flrunmanagerhost" env:"FL_RUN_MANAGER_HOST"`
		AppCommV2Port        int    `yaml:"appCommV2Port" long:"appcommv2port" env:"APPCOMMV2_PORT"`
		LogLevelStdOut       string `yaml:"logLevelStdOut" long:"logLevelStdOut" env:"LOG_LEVEL_STDOUT"`
		LogLevelFile         string `yaml:"logLevelFile" long:"logLevelFile" env:"LOG_LEVEL_FILE"`
		LearningApiWsAddress string `yaml:"learningApiWsAddress" long:"learning-api-ws" env:"WORKFLOW_LEARNING_API_WS_ADDRESS"`
	} `yaml:"manager"`
	Relay struct {
		Mode       string `yaml:"mode" long:"mode" env:"RELAY_MODE"`
		TLSMode    string `yaml:"tlsMode" long:"tls-mode" env:"RELAY_TLS_MODE"`
		AddressTCP string `yaml:"addressTCP" long:"address-tcp" env:"RELAY_ADDRESS_TCP"`
		// The relay's Flower address (host:port) every Flower run's requests are passed on to.
		AddressFlower string `yaml:"addressFlower" long:"address-flower" env:"RELAY_ADDRESS_FLOWER"`
	} `yaml:"relay"`
	Flower struct {
		// Port of the Flower API the Local Learning API registers Flower runs on; 0 turns Flower off.
		APIPort int `yaml:"apiPort" long:"flower-api-port" env:"FLOWER_API_PORT"`
		// Host the Flower API binds to, e.g. the controller's name on the Local Learning API's network, so tool
		// containers cannot reach it. Empty: all interfaces.
		APIHost string `yaml:"apiHost" long:"flower-api-host" env:"FLOWER_API_HOST"`
		// Ports for the Flower runs' listeners, which the clinics' Flower tools connect to.
		ProxyPortMin int `yaml:"proxyPortMin" long:"flower-proxy-port-min" env:"FLOWER_PROXY_PORT_MIN"`
		ProxyPortMax int `yaml:"proxyPortMax" long:"flower-proxy-port-max" env:"FLOWER_PROXY_PORT_MAX"`
	} `yaml:"flower"`
}

// NewConfig returns a Config with sensible defaults
func NewConfig() *Config {
	cfg := &Config{}
	cfg.Manager.FLRunManagerPort = 8002
	cfg.Manager.AppCommV2Port = 8003
	cfg.Manager.LogLevelStdOut = "info"
	cfg.Manager.LogLevelFile = "debug"
	cfg.Manager.LearningApiWsAddress = "ws://localhost:8080/ws"
	cfg.Relay.Mode = "prod"
	cfg.Relay.TLSMode = "on"
	cfg.Relay.AddressTCP = "localhost:9150"
	cfg.Relay.AddressFlower = "localhost:9142"
	cfg.Flower.APIPort = 8004
	cfg.Flower.ProxyPortMin = 8100
	cfg.Flower.ProxyPortMax = 8199
	return cfg
}

func main() {
	fmt.Println("  _____            _             _ _           ")
	fmt.Println(" / ____|          | |           | | |          ")
	fmt.Println("| |     ___  _ __ | |_ _ __ ___ | | | ___ _ __ ")
	fmt.Println("| |    / _ \\| '_ \\| __| '__/ _ \\| | |/ _ \\ '__|")
	fmt.Println("| |___| (_) | | | | |_| | | (_) | | |  __/ |   ")
	fmt.Println(" \\_____\\___/|_| |_|\\__|_|  \\___/|_|_|\\___|_|   ")
	fmt.Println("                                                 ")

	// Parse CLI flags into config
	var cliConfig Config
	_, err := flags.ParseArgs(&cliConfig, os.Args)
	if err != nil {
		panic("CLI args error: " + err.Error())
	}

	// Load configuration with priority: CLI -> ENV -> YAML -> defaults
	confInterface, err := util.LoadConfig(CONFIG_FILE, NewConfig(), &cliConfig)
	if err != nil {
		panic("Config loading error: " + err.Error())
	}

	// Print loaded config
	util.PrintConfig(confInterface)

	conf := confInterface.(*Config)
	// SET LOGGER
	logPath := logger.DEFAULTLOGDIR
	_ = os.MkdirAll(logPath, os.ModePerm)
	logger.Setup(logPath, conf.Manager.LogLevelStdOut, conf.Manager.LogLevelFile)
	logger.Info(MAIN, "", "Logger initialized. Logs directory: %s", logPath)

	dockerized := os.Getenv("FC_DOCKERIZED") == "1"
	if dockerized {
		logger.Info(MAIN, "", "Mode: Dockerized (isolated)")
	} else {
		logger.Info(MAIN, "", "Mode: Direct execution")
	}

	// START CONTROLLER
	logger.Info(MAIN, "", "Starting Controller...")
	run_manager := controller.NewFLRunManagerServiceHTTP(
		conf.Manager.FLRunManagerHost,
		conf.Manager.FLRunManagerPort,
		conf.Manager.AppCommV2Port,
		conf.Manager.LearningApiWsAddress,
		conf.Relay.AddressTCP,
		conf.Relay.Mode,
		conf.Relay.TLSMode,
	)
	// Create a channel for errors
	errs := make(chan error, 2)

	var flowerAPI *flower.APIServer
	if conf.Flower.APIPort > 0 {
		if conf.Relay.AddressFlower == "" {
			logger.Fatal(MAIN, "", "RELAY_ADDRESS_FLOWER is required while the Flower API is on (FLOWER_API_PORT > 0)")
		}
		relayTLS, err := relaycomm.ClientTLSConfig(conf.Relay.Mode, conf.Relay.TLSMode)
		if err != nil {
			logger.Fatal(MAIN, "", "Flower relay TLS error: %v", err)
		}
		flowerAPI = flower.NewAPIServer(flower.NewRuns(conf.Relay.AddressFlower, conf.Flower.ProxyPortMin, conf.Flower.ProxyPortMax, relayTLS))
		go func() { errs <- flowerAPI.Start(conf.Flower.APIHost, conf.Flower.APIPort) }()
	}

	// Start the controller in a background goroutine
	go func() {
		// We send the result of StartServer into the channel
		errs <- run_manager.StartServer()
	}()

	// Create a channel to listen for OS signals (Interrupt/Terminate)
	importSignals := make(chan os.Signal, 1)
	signal.Notify(importSignals, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errs:
		if err != nil {
			logger.Fatal(MAIN, "", "Controller crashed: %v", err)
		}
	case sig := <-importSignals:
		logger.Info(MAIN, "", "Received signal %v, shutting down gracefully...", sig)

		// 5. Call your shutdown logic
		if err := run_manager.Shutdown(); err != nil {
			logger.Error(MAIN, "", "Error during shutdown: %v", err)
		}
		if flowerAPI != nil {
			flowerAPI.Shutdown()
		}
	}

	logger.Info(MAIN, "", "Application exited.")

}
