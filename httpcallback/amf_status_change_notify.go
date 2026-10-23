// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0
//

package httpcallback

import (
	"net/http"

	"github.com/Shiva-Marshall/Tossi-libs/openapi"
	"github.com/Shiva-Marshall/Tossi-libs/openapi/models"
	"github.com/Shiva-Marshall/Tossi-libs/openapi/utils"
	"github.com/Shiva-Marshall/Tossi-libs/util/httpwrapper"
	"github.com/gin-gonic/gin"
	"github.com/omec-project/pcf/logger"
	"github.com/omec-project/pcf/producer"
)

func HTTPAmfStatusChangeNotify(c *gin.Context) {
	var amfStatusChangeNotification models.AmfStatusChangeNotification

	requestBody, err := c.GetRawData()
	if err != nil {
		problemDetail := utils.ProblemDetailsSystemFailure(err.Error())
		logger.CallbackLog.Errorf("Get Request Body error: %+v", err)
		c.JSON(http.StatusInternalServerError, problemDetail)
		return
	}

	err = openapi.Decode(&amfStatusChangeNotification, requestBody, "application/json")
	if err != nil {
		problemDetail := "[Request Body] " + err.Error()
		rsp := utils.ProblemDetailsMalformedRequestSyntax(problemDetail)
		logger.CallbackLog.Errorln(problemDetail)
		c.JSON(http.StatusBadRequest, rsp)
		return
	}

	req := httpwrapper.NewRequest(c.Request, amfStatusChangeNotification)

	rsp := producer.HandleAmfStatusChangeNotify(req)

	if rsp.Status == http.StatusNoContent {
		c.Status(rsp.Status)
	} else {
		responseBody, err := openapi.SetBody(rsp.Body, "application/json")
		if err != nil {
			logger.CallbackLog.Errorln(err)
			problemDetails := utils.ProblemDetailsSystemFailure(err.Error())
			c.JSON(http.StatusInternalServerError, problemDetails)
		} else {
			c.Data(rsp.Status, "application/json", responseBody.Bytes())
		}
	}
}
