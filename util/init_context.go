// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2024 Canonical Ltd.
// SPDX-License-Identifier: Apache-2.0
//

package util

import (
	"os"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/google/uuid"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/factory"
	"github.com/TOSSI-Foundation/tossi-pcf/logger"
)

// InitPcfContext Init PCF Context from config file
func InitPcfContext(context *pcfContext.PCFContext) {
	config := factory.PcfConfig
	logger.UtilLog.Infow("Configuration loaded", "version", config.Info.Version, "description", config.Info.Description)
	configuration := config.Configuration
	context.NfId = uuid.New().String()
	if configuration.PcfName != "" {
		context.Name = configuration.PcfName
	}

	sbi := configuration.Sbi
	context.NrfUri = configuration.NrfUri
	context.UriScheme = ""
	context.RegisterIPv4 = factory.PCF_DEFAULT_IPV4 // default localhost
	context.SBIPort = factory.PCF_DEFAULT_PORT_INT  // default port
	if sbi != nil {
		if sbi.Scheme != "" {
			context.UriScheme = models.UriScheme(sbi.Scheme)
		}
		if sbi.RegisterIPv4 != "" {
			context.RegisterIPv4 = sbi.RegisterIPv4
		}
		if sbi.Port != 0 {
			context.SBIPort = sbi.Port
		}
		if sbi.Scheme == "https" {
			context.UriScheme = models.URISCHEME_HTTPS
		} else {
			context.UriScheme = models.URISCHEME_HTTP
		}
		if tls := sbi.TLS; tls != nil {
			if tls.Key != "" {
				context.Key = tls.Key
			}
			if tls.PEM != "" {
				context.PEM = tls.PEM
			}
		}

		context.BindingIPv4 = os.Getenv(sbi.BindingIPv4)
		if context.BindingIPv4 != "" {
			logger.UtilLog.Infow("Reading the SBI server address from the environment")
		} else {
			context.BindingIPv4 = sbi.BindingIPv4
			if context.BindingIPv4 == "" {
				logger.UtilLog.Warnw("Server IPv4 address unreadable: using 0.0.0.0")
				context.BindingIPv4 = "0.0.0.0"
			}
		}
	}
	context.EnableNrfCaching = configuration.EnableNrfCaching
	if configuration.EnableNrfCaching {
		if configuration.NrfCacheEvictionInterval == 0 {
			context.NrfCacheEvictionInterval = time.Duration(900) // 15 mins
		} else {
			context.NrfCacheEvictionInterval = time.Duration(configuration.NrfCacheEvictionInterval)
		}
	}
	serviceList := configuration.ServiceList
	context.InitNFService(serviceList, config.Info.Version)
	context.TimeFormat = configuration.TimeFormat
	context.DefaultBdtRefId = configuration.DefaultBdtRefId
	for _, service := range context.NfService {
		context.PcfServiceUris[service.ServiceName] = service.GetApiPrefix() + "/" + string(service.ServiceName) + "/" + service.Versions[0].ApiVersionInUri
		pcfSuppFeats, err := pcfContext.NewSupportedFeature(service.GetSupportedFeatures())
		if err != nil {
			logger.UtilLog.Errorw("NewSupportedFeature failed", "error", err)
			pcfSuppFeats = pcfContext.NewEmptySupportedFeature()
		}
		context.PcfSuppFeats[service.ServiceName] = *pcfSuppFeats
	}
}
