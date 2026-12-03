// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

import (
	"context"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Nnrf_NFDiscovery"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	"github.com/google/uuid"
	"github.com/TOSSI-Foundation/tossi-pcf/consumer"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/logger"
	"github.com/TOSSI-Foundation/tossi-pcf/util"
)

func HandleGetBDTPolicyContextRequest(request *httpwrapper.Request) *httpwrapper.Response {
	logger.Bdtpolicylog.Infow("BDT policy context read request received")
	bdtPolicyID := request.Params["bdtPolicyId"]
	response, problemDetails := getBDTPolicyContextProcedure(bdtPolicyID)
	if response != nil {
		// status code is based on SPEC, and option headers
		return httpwrapper.NewResponse(http.StatusOK, nil, response)
	} else if problemDetails != nil {
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
	problemDetails = utils.ProblemDetailsUnspecified()
	return httpwrapper.NewResponse(http.StatusForbidden, nil, problemDetails)
}

func getBDTPolicyContextProcedure(bdtPolicyID string) (
	response *models.BdtPolicy, problemDetails *models.ProblemDetails,
) {
	logger.Bdtpolicylog.Debugw("Handle BDT Policy GET")
	// check bdtPolicyID from pcfUeContext
	if value, ok := pcfContext.PCF_Self().BdtPolicyPool.Load(bdtPolicyID); ok {
		bdtPolicy := value.(*models.BdtPolicy)
		return bdtPolicy, nil
	} else {
		// not found
		problemDetail := utils.ProblemDetailsContextNotFound("Cannot find bdtPolicyID related resource")
		logger.Bdtpolicylog.Warnw("Get BDT policy context procedure failed", "detail", tossilog.Text(problemDetail.GetDetail()))
		return nil, problemDetail
	}
}

// HandleUpdateBDTPolicyContextProcedure Update an Individual BDT policy (choose policy data)
func HandleUpdateBDTPolicyContextProcedure(request *httpwrapper.Request) *httpwrapper.Response {
	logger.Bdtpolicylog.Infow("BDT policy context update request received")
	requestDataType := request.Body.(models.BdtPolicyDataPatch)
	bdtPolicyID := request.Params["bdtPolicyId"]
	response, problemDetails := updateBDTPolicyContextProcedure(requestDataType, bdtPolicyID)
	if response != nil {
		// status code is based on SPEC, and option headers
		return httpwrapper.NewResponse(http.StatusOK, nil, response)
	} else if problemDetails != nil {
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
	problemDetails = utils.ProblemDetailsUnspecified()
	return httpwrapper.NewResponse(http.StatusForbidden, nil, problemDetails)
}

func updateBDTPolicyContextProcedure(request models.BdtPolicyDataPatch, bdtPolicyID string) (
	response *models.BdtPolicy, problemDetails *models.ProblemDetails,
) {
	logger.Bdtpolicylog.Infow("BDT policy update request received")
	// check bdtPolicyID from pcfUeContext
	pcfSelf := pcfContext.PCF_Self()

	var bdtPolicy *models.BdtPolicy
	if value, ok := pcfContext.PCF_Self().BdtPolicyPool.Load(bdtPolicyID); ok {
		bdtPolicy = value.(*models.BdtPolicy)
	} else {
		// not found
		problemDetail := utils.ProblemDetailsContextNotFound("Cannot find bdtPolicyID related resource")
		logger.Bdtpolicylog.Warnw("Update BDT policy context procedure failed", "detail", tossilog.Text(problemDetail.GetDetail()))
		return nil, problemDetail
	}

	for _, policy := range bdtPolicy.BdtPolData.TransfPolicies {
		if policy.TransPolicyId == request.SelTransPolicyId {
			polData := bdtPolicy.BdtPolData
			polReq := bdtPolicy.BdtReqData
			polData.SelTransPolicyId = openapi.PtrInt32(request.SelTransPolicyId)
			bdtData := models.BdtData{
				AspId:       polReq.AspId,
				TransPolicy: policy,
				BdtRefId:    openapi.PtrString(polData.BdtRefId),
			}
			if polReq.NwAreaInfo != nil {
				bdtData.NwAreaInfo = polReq.NwAreaInfo
			}
			client := util.GetNudrClient(getDefaultUdrUri(pcfSelf))
			apiCreateIndividualBdtDataRequest := client.IndividualBdtDataDocumentAPI.CreateIndividualBdtData(context.Background(), bdtData.GetBdtRefId())
			apiCreateIndividualBdtDataRequest = apiCreateIndividualBdtDataRequest.BdtData(bdtData)
			_, rsp, err := client.IndividualBdtDataDocumentAPI.CreateIndividualBdtDataExecute(apiCreateIndividualBdtDataRequest)
			if err != nil {
				logger.Bdtpolicylog.Warnw("Storing BDT data failed", "error", err.Error())
			}
			if rsp != nil && rsp.Body != nil {
				defer func() {
					if rspCloseErr := rsp.Body.Close(); rspCloseErr != nil {
						logger.Bdtpolicylog.Errorw("PolicyDataBdtDataBdtReferenceIdPut response body cannot close", "error", rspCloseErr)
					}
				}()
			}
			logger.Bdtpolicylog.Debugw("BdtPolicyID has Updated", "bdt_policy_id", bdtPolicyID, "sel_trans_policy_id", request.SelTransPolicyId)
			return bdtPolicy, nil
		}
	}
	problemDetail := utils.ProblemDetailsContextNotFound(
		fmt.Sprintf("Cannot find TransPolicyId[%d] in TransfPolicies with bdtPolicyID[%s]",
			request.SelTransPolicyId, bdtPolicyID))
	logger.Bdtpolicylog.Warnw("Update BDT policy context procedure failed", "detail", tossilog.Text(problemDetail.GetDetail()))
	return nil, problemDetail
}

// HandleCreateBDTPolicyContextRequest Create a new Individual BDT policy
func HandleCreateBDTPolicyContextRequest(request *httpwrapper.Request) *httpwrapper.Response {
	logger.Bdtpolicylog.Infow("BDT policy context create request received")
	requestMsg := request.Body.(models.BdtReqData)
	header, response, problemDetails := createBDTPolicyContextProcedure(&requestMsg)
	if response != nil {
		// status code is based on SPEC, and option headers
		return httpwrapper.NewResponse(http.StatusCreated, header, response)
	} else if problemDetails != nil {
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	} else {
		return httpwrapper.NewResponse(http.StatusNotFound, nil, nil)
	}
}

func createBDTPolicyContextProcedure(request *models.BdtReqData) (
	header http.Header, response *models.BdtPolicy, problemDetails *models.ProblemDetails,
) {
	response = &models.BdtPolicy{}
	logger.Bdtpolicylog.Debugw("Handle BDT Policy Create")

	pcfSelf := pcfContext.PCF_Self()
	udrUri := getDefaultUdrUri(pcfSelf)
	if udrUri == "" {
		// Can't find any UDR support this Ue
		problemDetails = utils.ProblemDetailsWithCause("UDR not found", http.StatusServiceUnavailable, "Cannot find any UDR that supports this PCF", utils.CauseUdrNotFound)
		logger.Bdtpolicylog.Warnw("Create BDT policy context procedure failed", "detail", tossilog.Text(problemDetails.GetDetail()))
		return nil, nil, problemDetails
	}
	pcfSelf.SetDefaultUdrURI(udrUri)

	// Query BDT DATA array from UDR
	client := util.GetNudrClient(udrUri)
	apiReadBdtDataRequest := client.BdtDataStoreAPI.ReadBdtData(context.Background())
	bdtDatas, httpResponse, err := client.BdtDataStoreAPI.ReadBdtDataExecute(apiReadBdtDataRequest)
	if err != nil || httpResponse == nil || httpResponse.StatusCode != http.StatusOK {
		var detail string
		if err != nil {
			detail = err.Error()
		} else if httpResponse == nil {
			detail = "Query to UDR failed: no response"
		} else {
			detail = fmt.Sprintf("Query to UDR failed: unexpected status %s", httpResponse.Status)
		}
		problemDetails = utils.ProblemDetailsWithCause("UDR query failed", http.StatusServiceUnavailable, detail, utils.CauseUdrQueryFailed)
		logger.Bdtpolicylog.Warnw("Query to the UDR failed")
		return nil, nil, problemDetails
	}
	defer func() {
		if rspCloseErr := httpResponse.Body.Close(); rspCloseErr != nil {
			logger.Bdtpolicylog.Errorw("PolicyDataBdtDataGet response body cannot close", "error", rspCloseErr)
		}
	}()
	// TODO: decide BDT Policy from other bdt policy data
	var reqCopy models.BdtReqData
	if err = util.DeepCopyViaJSON(*request, &reqCopy); err != nil {
		logger.Bdtpolicylog.Errorw("Failed to copy BDT request data", "error", err)
		return nil, nil, utils.ProblemDetailsSystemFailure("failed to copy BDT request data")
	}
	response.BdtReqData = &reqCopy
	var bdtData *models.BdtData
	var bdtPolicyData models.BdtPolicyData
	for _, data := range bdtDatas {
		// If ASP has exist, use its background data policy
		if request.AspId == data.AspId {
			bdtData = &data
			break
		}
	}
	// Only support one bdt policy, TODO: more policy for decision
	if bdtData != nil {
		// found
		// modify policy according to new request
		bdtData.TransPolicy.RecTimeInt = request.DesTimeInt
	} else {
		// use default bdt policy, TODO: decide bdt transfer data policy
		bdtData = &models.BdtData{
			AspId:       request.AspId,
			BdtRefId:    openapi.PtrString(uuid.New().String()),
			TransPolicy: getDefaultTransferPolicy(1, request.DesTimeInt),
		}
	}
	if request.NwAreaInfo != nil {
		bdtData.NwAreaInfo = request.NwAreaInfo
	}
	bdtPolicyData.SelTransPolicyId = openapi.PtrInt32(bdtData.TransPolicy.TransPolicyId)
	// no support feature in subclause 5.8 of TS29554
	bdtPolicyData.BdtRefId = bdtData.GetBdtRefId()
	bdtPolicyData.TransfPolicies = append(bdtPolicyData.TransfPolicies, bdtData.TransPolicy)
	response.BdtPolData = &bdtPolicyData
	bdtPolicyID, err := pcfSelf.AllocBdtPolicyID()
	if err != nil {
		problemDetails = utils.ProblemDetailsWithCause("Allocation failed", http.StatusServiceUnavailable, "Allocate bdtPolicyID failed", utils.CauseAllocBdtPolicyIdFailed)
		logger.Bdtpolicylog.Warnw("Could not allocate a BDT policy ID")
		return nil, nil, problemDetails
	}

	pcfSelf.BdtPolicyPool.Store(bdtPolicyID, response)

	var updateRsp *http.Response
	apiCreateIndividualBdtDataRequest := client.IndividualBdtDataDocumentAPI.CreateIndividualBdtData(context.Background(),
		bdtPolicyData.BdtRefId)
	apiCreateIndividualBdtDataRequest = apiCreateIndividualBdtDataRequest.BdtData(*bdtData)
	_, rsp, rspErr := client.IndividualBdtDataDocumentAPI.CreateIndividualBdtDataExecute(apiCreateIndividualBdtDataRequest)
	if rspErr != nil {
		logger.Bdtpolicylog.Warnw("Storing BDT data in the UDR failed", "error", rspErr.Error())
	} else {
		updateRsp = rsp
	}
	defer func() {
		if updateRsp != nil && updateRsp.Body != nil {
			if rspCloseErr := updateRsp.Body.Close(); rspCloseErr != nil {
				logger.Bdtpolicylog.Errorw("PolicyDataBdtDataBdtReferenceIdPut response body cannot close", "error", rspCloseErr)
			}
		}
	}()

	locationHeader := util.GetResourceUri(models.SERVICENAME_NPCF_BDTPOLICYCONTROL, bdtPolicyID)
	header = http.Header{
		locationHeaderKey: {locationHeader},
	}
	logger.Bdtpolicylog.Debugw("BDT Policy Id Create", "bdt_policy_id", bdtPolicyID)
	return header, response, problemDetails
}

func getDefaultUdrUri(context *pcfContext.PCFContext) string {
	context.DefaultUdrURILock.RLock()
	defer context.DefaultUdrURILock.RUnlock()
	resp, err := consumer.SendSearchNFInstances(context.NrfUri, models.NFTYPE_UDR, models.NFTYPE_PCF, func(request Nnrf_NFDiscovery.ApiSearchNFInstancesRequest) Nnrf_NFDiscovery.ApiSearchNFInstancesRequest {
		return request.ServiceNames([]models.ServiceName{models.SERVICENAME_NUDR_DR})
	})
	if err != nil {
		return ""
	}
	for _, nfProfile := range resp.NfInstances {
		udruri := util.SearchNFServiceUri(nfProfile, models.SERVICENAME_NUDR_DR, models.NFSERVICESTATUS_REGISTERED)
		if udruri != "" {
			return udruri
		}
	}
	return ""
}

// get default background data transfer policy
func getDefaultTransferPolicy(transferPolicyId int32, timeWindow models.TimeWindow) models.TransferPolicy {
	return models.TransferPolicy{
		TransPolicyId: transferPolicyId,
		RecTimeInt:    timeWindow,
		RatingGroup:   1,
	}
}
