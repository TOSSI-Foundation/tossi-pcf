// SPDX-FileCopyrightText: 2025 Canonical Ltd.
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2024 Intel Corporation
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0
//

package service

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	openapiLogger "github.com/TOSSI-Foundation/Tossi-libs/openapi/logger"
	nrfCache "github.com/TOSSI-Foundation/Tossi-libs/openapi/nrfcache"
	"github.com/TOSSI-Foundation/Tossi-libs/util/http2_util"
	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/gin-contrib/cors"
	"github.com/TOSSI-Foundation/tossi-pcf/ampolicy"
	"github.com/TOSSI-Foundation/tossi-pcf/bdtpolicy"
	"github.com/TOSSI-Foundation/tossi-pcf/callback"
	"github.com/TOSSI-Foundation/tossi-pcf/consumer"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/factory"
	"github.com/TOSSI-Foundation/tossi-pcf/httpcallback"
	"github.com/TOSSI-Foundation/tossi-pcf/internal/notifyevent"
	"github.com/TOSSI-Foundation/tossi-pcf/logger"
	"github.com/TOSSI-Foundation/tossi-pcf/metrics"
	"github.com/TOSSI-Foundation/tossi-pcf/nfregistration"
	"github.com/TOSSI-Foundation/tossi-pcf/oam"
	"github.com/TOSSI-Foundation/tossi-pcf/policyauthorization"
	"github.com/TOSSI-Foundation/tossi-pcf/polling"
	"github.com/TOSSI-Foundation/tossi-pcf/smpolicy"
	"github.com/TOSSI-Foundation/tossi-pcf/uepolicy"
	"github.com/TOSSI-Foundation/tossi-pcf/util"
	"github.com/urfave/cli/v3"
)

type PCF struct{}

type (
	// Config information.
	Config struct {
		cfg string
	}
)

var config Config

var pcfCLi = []cli.Flag{
	&cli.StringFlag{
		Name:     "cfg",
		Usage:    "pcf config file",
		Required: true,
	},
}

func (*PCF) GetCliCmd() (flags []cli.Flag) {
	return pcfCLi
}

func (pcf *PCF) Initialize(c *cli.Command) error {
	config = Config{
		cfg: c.String("cfg"),
	}

	absPath, err := filepath.Abs(config.cfg)
	if err != nil {
		logger.CfgLog.Errorw("Initialize failed", "error", err)
		return err
	}

	if err := factory.InitConfigFactory(absPath); err != nil {
		return err
	}

	pcf.setLogLevel()

	if err := factory.CheckConfigVersion(); err != nil {
		return err
	}

	factory.PcfConfig.CfgLocation = absPath

	return nil
}

func (pcf *PCF) setLogLevel() {
	cfgLogger := factory.PcfConfig.Logger
	if cfgLogger == nil {
		logger.InitLog.Warnw("No log level in the configuration: using the default")
		return
	}

	utilLogger.ApplyLogSetting("PCF", cfgLogger.PCF, logger.InitLog, logger.SetLogLevel)
	utilLogger.ApplyLogSetting("OpenApi", cfgLogger.OpenApi, openapiLogger.OpenapiLog, openapiLogger.SetLogLevel)
	utilLogger.ApplyLogSetting("Util", cfgLogger.Util, utilLogger.UtilLog, utilLogger.SetLogLevel)
}

func (pcf *PCF) Start() {
	logger.InitLog.Infow("Starting the NF services")
	router := utilLogger.NewGinWithZap(logger.GinLog)

	bdtpolicy.AddService(router)
	smpolicy.AddService(router)
	ampolicy.AddService(router)
	uepolicy.AddService(router)
	policyauthorization.AddService(router)
	httpcallback.AddService(router)
	oam.AddService(router)
	callback.AddService(router)

	go metrics.InitMetrics()

	router.Use(cors.New(cors.Config{
		AllowMethods: []string{"GET", "POST", "OPTIONS", "PUT", "PATCH", "DELETE"},
		AllowHeaders: []string{
			"Origin", "Content-Length", "Content-Type", "User-Agent",
			"Referrer", "Host", "Token", "X-Requested-With",
		},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: true,
		AllowAllOrigins:  true,
		MaxAge:           86400,
	}))

	if err := notifyevent.RegisterNotifyDispatcher(); err != nil {
		logger.InitLog.Errorw("Register NotifyDispatcher error")
	}

	self := pcfContext.PCF_Self()
	util.InitPcfContext(self)

	addr := fmt.Sprintf("%s:%d", self.BindingIPv4, self.SBIPort)

	if self.EnableNrfCaching {
		logger.InitLog.Infow("NRF discovery cache on")
		nrfCache.InitNrfCaching(self.NrfCacheEvictionInterval*time.Second, consumer.SendNfDiscoveryToNrf)
	}

	nfProfileConfigChan := make(chan consumer.NfProfileDynamicConfig, 100)
	ctx, cancelServices := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		polling.StartPollingService(ctx, factory.PcfConfig.Configuration.WebuiUri, nfProfileConfigChan)
	}()
	if factory.PcfConfig.Configuration.EnableNfLoadReport {
		cpus := nfregistration.EnableLoadReport(factory.PcfConfig.Configuration.NfLoadCpus)
		logger.InitLog.Infow("NF load is reported in the NRF heartbeat, as a percentage of the CPUs", "cpus", cpus)
	}
	go func() {
		defer wg.Done()
		nfregistration.StartNfRegistrationService(ctx, nfProfileConfigChan)
	}()

	signalChannel := make(chan os.Signal, 1)
	signal.Notify(signalChannel, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signalChannel
		pcf.Terminate(cancelServices, &wg)
		os.Exit(0)
	}()

	sslLog := filepath.Dir(factory.PcfConfig.CfgLocation) + "/sslkey.log"
	server, err := http2_util.NewServer(addr, sslLog, router)
	if server == nil {
		logger.InitLog.Errorw("Initialize HTTP server failed", "error", err)
		return
	}

	if err != nil {
		logger.InitLog.Warnw("SBI server could not be set up", "error", err)
	}

	serverScheme := factory.PcfConfig.Configuration.Sbi.Scheme
	switch serverScheme {
	case "http":
		err = server.ListenAndServe()
	case "https":
		err = server.ListenAndServeTLS(self.PEM, self.Key)
	default:
		logger.InitLog.Fatalw("HTTP server setup failed: invalid server scheme", "server_scheme", utilLogger.Text(serverScheme))
		return
	}

	if err != nil {
		logger.InitLog.Fatalw("HTTP server setup failed", "error", err)
	}
}

func (pcf *PCF) Terminate(cancelServices context.CancelFunc, wg *sync.WaitGroup) {
	logger.InitLog.Infow("TossiCore PCF stopping")
	cancelServices()
	nfregistration.DeregisterNF()
	wg.Wait()
	logger.InitLog.Infow("TossiCore PCF stopped")
}
