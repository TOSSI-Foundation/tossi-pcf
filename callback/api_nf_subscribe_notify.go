// SPDX-FileCopyrightText: 2022 Infosys Limited
// SPDX-FileCopyrightText: 2024 Canonical Ltd.
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

import (
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	"github.com/gin-gonic/gin"
	"github.com/TOSSI-Foundation/tossi-pcf/consumer"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/logger"
	"github.com/TOSSI-Foundation/tossi-pcf/producer"
)

func HTTPNfSubscriptionStatusNotify(c *gin.Context) {
	var nfSubscriptionStatusNotification models.NotificationData

	requestBody, err := c.GetRawData()
	if err != nil {
		logger.CallbackLog.Errorw("Get Request Body failed", "error", err)
		problemDetail := utils.ProblemDetailsSystemFailure(err.Error())
		c.JSON(http.StatusInternalServerError, problemDetail)
		return
	}

	err = openapi.Decode(&nfSubscriptionStatusNotification, requestBody, "application/json")
	if err != nil {
		problemDetail := "[Request Body] " + err.Error()
		rsp := utils.ProblemDetailsMalformedRequestSyntax(problemDetail)
		logger.CallbackLog.Errorw("NF subscription status notify failed", "problem_detail", tossilog.Text(problemDetail))
		c.JSON(http.StatusBadRequest, rsp)
		return
	}

	req := httpwrapper.NewRequest(c.Request, nfSubscriptionStatusNotification)

	rsp := producer.HandleNfSubscriptionStatusNotify(req)

	responseBody, err := openapi.SetBody(rsp.Body, "application/json")
	if err != nil {
		logger.CallbackLog.Errorw("NF subscription status notify failed", "error", err)
		problemDetails := utils.ProblemDetailsSystemFailure(err.Error())
		c.JSON(http.StatusInternalServerError, problemDetails)
	} else if rsp.Body != nil {
		c.Data(rsp.Status, "application/json", responseBody.Bytes())
		if nfSubscriptionStatusNotification.Event != models.NOTIFICATIONEVENTTYPE_NF_DEREGISTERED {
			return
		}
		nfID := nfSubscriptionStatusNotification.NfProfile.GetNfInstanceId()
		pcfSelf := pcfContext.PCF_Self()
		value, found := pcfSelf.NfStatusSubscriptions.Load(nfID)
		if !found {
			logger.ConsumerLog.Warnw("No NRF subscription found for this NF instance", "nf_instance", nfID)
			return
		}
		subID := value.(string)
		problem, err := consumer.SendRemoveSubscription(subID)
		if err != nil {
			logger.ConsumerLog.Errorw("Failed to remove NRF subscription", "subscription", subID, "error", err)
			return
		}
		if problem != nil {
			logger.ConsumerLog.Warnw("NRF reported a problem while removing a subscription", "subscription", subID, "status", problem.GetStatus(), "cause", problem.GetCause(), "detail", problem.GetDetail())
			return
		}
		pcfSelf.NfStatusSubscriptions.Delete(nfID)
	}
}
