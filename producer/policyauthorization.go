// SPDX-FileCopyrightText: 2025 Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/internal/notifyevent"
	"github.com/TOSSI-Foundation/tossi-pcf/logger"
	stats "github.com/TOSSI-Foundation/tossi-pcf/metrics"
	"github.com/TOSSI-Foundation/tossi-pcf/util"
)

const appSessionCallbackTimeout = 10 * time.Second

var appSessionCallbackHTTPClient = &http.Client{Timeout: appSessionCallbackTimeout}

func postAppSessionCallbackJSON(uri string, request any, callbackName string) {
	payload, err := json.Marshal(request)
	if err != nil {
		logger.PolicyAuthorizationlog.Warnw("Callback request could not be encoded", "callback", callbackName, "error", err.Error())
		return
	}

	requestCtx, cancel := context.WithTimeout(context.Background(), appSessionCallbackTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, uri, bytes.NewReader(payload))
	if err != nil {
		logger.PolicyAuthorizationlog.Warnw("Callback request could not be built", "callback", callbackName, "error", err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	httpResponse, err := appSessionCallbackHTTPClient.Do(req)
	if err != nil {
		if httpResponse != nil {
			logger.PolicyAuthorizationlog.Warnw("Callback answered with an error", "callback", callbackName, "status", httpResponse.Status)
		} else {
			logger.PolicyAuthorizationlog.Warnw("Callback failed", "callback", callbackName, "error", err.Error())
		}
		return
	} else if httpResponse == nil {
		logger.PolicyAuthorizationlog.Warnw("Callback failed: no HTTP response", "callback", callbackName)
		return
	}
	defer func() {
		if rspCloseErr := httpResponse.Body.Close(); rspCloseErr != nil {
			logger.PolicyAuthorizationlog.Errorw("Response body cannot close", "callback_name", callbackName, "error", rspCloseErr)
		}
	}()
	if httpResponse.StatusCode != http.StatusOK && httpResponse.StatusCode != http.StatusNoContent {
		logger.PolicyAuthorizationlog.Warnw("Callback failed", "callback", callbackName)
	} else {
		logger.PolicyAuthorizationlog.Debugw("Send Success", "callback_name", callbackName)
	}
}

func transferAfRoutReqRmToAfRoutReq(AfRoutReqRm models.AfRoutingRequirementRm) *models.AfRoutingRequirement {
	spVal := models.SpatialValidity{
		PresenceInfoList: AfRoutReqRm.SpVal.Get().GetPresenceInfoList(),
	}
	afRoutReq := models.AfRoutingRequirement{
		AppReloc:     AfRoutReqRm.AppReloc,
		RouteToLocs:  AfRoutReqRm.RouteToLocs,
		SpVal:        &spVal,
		TempVals:     AfRoutReqRm.TempVals,
		UpPathChgSub: AfRoutReqRm.UpPathChgSub,
	}
	return &afRoutReq
}

func transferMedCompRmToMedComp(medCompRm *models.MediaComponentRm) *models.MediaComponent {
	// Every part of an update's media component is optional, and a missing one comes as nil: it is copied only when
	// present. Dereferencing them blindly made every PATCH of an app session panic (11-11: the IMS's update of a call's
	// media, which every video call sends, answered 500 and the call's bearers stayed as first offered).
	medSubComps := make(map[string]models.MediaSubComponent)
	for id, medSubCompRm := range medCompRm.GetMedSubComps() {
		medSubComps[id] = models.MediaSubComponent{
			AfSigProtocol:    medSubCompRm.AfSigProtocol,
			EthfDescs:        medSubCompRm.EthfDescs,
			FNum:             medSubCompRm.FNum,
			FDescs:           medSubCompRm.FDescs,
			AddInfoFlowDescs: medSubCompRm.AddInfoFlowDescs,
			FStatus:          medSubCompRm.FStatus,
			MarBwDl:          medSubCompRm.MarBwDl.Get(),
			MarBwUl:          medSubCompRm.MarBwUl.Get(),
			TosTrCl:          medSubCompRm.TosTrCl.Get(),
			FlowUsage:        medSubCompRm.FlowUsage,
			EvSubsc:          transferEvSubscRm(medSubCompRm.EvSubsc.Get()),
		}
	}
	medComp := models.MediaComponent{
		AfAppId:     medCompRm.AfAppId,
		ContVer:     medCompRm.ContVer,
		Codecs:      medCompRm.Codecs,
		FStatus:     medCompRm.FStatus,
		MarBwDl:     openapi.PtrString(medCompRm.GetMarBwDl()),
		MarBwUl:     openapi.PtrString(medCompRm.GetMarBwUl()),
		MedCompN:    medCompRm.MedCompN,
		MedSubComps: &medSubComps,
		MedType:     medCompRm.MedType,
		MirBwDl:     openapi.PtrString(medCompRm.GetMirBwDl()),
		MirBwUl:     openapi.PtrString(medCompRm.GetMirBwUl()),
		ResPrio:     medCompRm.ResPrio,
	}
	if medCompRm.HasAfRoutReq() { // an empty one would read as "route this traffic" to the procedure
		medComp.AfRoutReq = transferAfRoutReqRmToAfRoutReq(medCompRm.GetAfRoutReq())
	}
	return &medComp
}

// transferEvSubscRm is a media sub-component's event subscription of an update, nil when the update carries none.
func transferEvSubscRm(rm *models.EventsSubscReqDataRm) *models.EventsSubscReqData {
	if rm == nil {
		return nil
	}
	ev := &models.EventsSubscReqData{
		Events:          rm.Events,
		NotifUri:        rm.NotifUri,
		ReqQosMonParams: rm.ReqQosMonParams,
		QosMon:          transferQosMonRm(rm.QosMon.Get()),
		QosMonDatRate:   transferQosMonRm(rm.QosMonDatRate.Get()),
		PdvReqMonParams: rm.PdvReqMonParams,
		PdvMon:          transferQosMonRm(rm.PdvMon.Get()),
		CongestMon:      transferQosMonRm(rm.CongestMon.Get()),
		ReqAnis:         rm.ReqAnis,
		NotifCorreId:    rm.NotifCorreId,
		AvrgWndw:        rm.AvrgWndw.Get(),
	}
	if u := rm.UsgThres.Get(); u != nil {
		ev.UsgThres = &models.UsageThreshold{
			Duration:       u.Duration.Get(),
			TotalVolume:    u.TotalVolume.Get(),
			DownlinkVolume: u.DownlinkVolume.Get(),
			UplinkVolume:   u.UplinkVolume.Get(),
		}
	}
	return ev
}

// transferQosMonRm is a QoS monitoring threshold set of an update, nil when absent.
func transferQosMonRm(rm *models.QosMonitoringInformationRm) *models.QosMonitoringInformation {
	if rm == nil {
		return nil
	}
	return &models.QosMonitoringInformation{
		RepThreshDl:        rm.RepThreshDl,
		RepThreshUl:        rm.RepThreshUl,
		RepThreshRp:        rm.RepThreshRp,
		RepThreshDatRateUl: rm.RepThreshDatRateUl.Get(),
		RepThreshDatRateDl: rm.RepThreshDatRateDl.Get(),
		ConThreshDl:        rm.ConThreshDl.Get(),
		ConThreshUl:        rm.ConThreshUl.Get(),
	}
}

// HandlePostAppSessionsContext - Creates a new Individual Application Session Context resource
// Initial provisioning of service information (DONE)
// Gate control (DONE)
// Initial provisioning of sponsored connectivity information (DONE)
// Subscriptions to Service Data Flow QoS notification control (DONE)
// Subscription to Service Data Flow Deactivation (DONE)
// Initial provisioning of traffic routing information (DONE)
// Subscription to resources allocation outcome (DONE)
// Invocation of Multimedia Priority Services (TODO)
// Support of content versioning (TODO)
func HandlePostAppSessionsContext(request *httpwrapper.Request) *httpwrapper.Response {
	logger.PolicyAuthorizationlog.Debugw("Handle Create AppSessions")

	appSessCtx := request.Body.(models.AppSessionContext)

	response, locationHeader, problemDetails := postAppSessCtxProcedure(&appSessCtx)

	if response != nil {
		headers := http.Header{
			locationHeaderKey: {locationHeader},
		}
		stats.IncrementPcfPolicyAuthorizationStats("create", "application_sessions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusCreated, headers, response)
	} else if problemDetails != nil {
		stats.IncrementPcfPolicyAuthorizationStats("create", "application_sessions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
	problemDetails = utils.ProblemDetailsUnspecified()
	stats.IncrementPcfPolicyAuthorizationStats("create", "events_subscription", "FAILURE")
	return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
}

func postAppSessCtxProcedure(appSessCtx *models.AppSessionContext) (*models.AppSessionContext,
	string, *models.ProblemDetails,
) {
	ascReqData := appSessCtx.AscReqData
	pcfSelf := pcfContext.PCF_Self()

	// Initial BDT policy indication(the only one which is not related to session)
	if ascReqData.Get().GetBdtRefId() != "" {
		logger.PolicyAuthorizationlog.Infow("BDT policy indication received", "bdt_ref_id", ascReqData.Get().GetBdtRefId())
		if err := handleBDTPolicyInd(pcfSelf, appSessCtx); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.ERROR_REQUEST_PARAMETERS)
			logger.PolicyAuthorizationlog.Errorw("BDT Policy Indication failed", "error", err)
			return nil, "", problemDetail
		}
		appSessID := fmt.Sprintf("BdtRefId-%s", ascReqData.Get().GetBdtRefId())
		data := pcfContext.AppSessionData{
			AppSessionId:      appSessID,
			AppSessionContext: appSessCtx,
		}
		pcfSelf.AppSessionPool.Store(appSessID, &data)
		locationHeader := util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSessID)
		logger.PolicyAuthorizationlog.Infow("Application session created", "app_session_id", appSessID)
		return appSessCtx, locationHeader, nil
	}
	if ascReqData.Get().GetUeIpv4() == "" && ascReqData.Get().GetUeIpv6() == "" && ascReqData.Get().GetUeMac() == "" {
		logger.PolicyAuthorizationlog.Errorw("UE address identifiers are all empty (IPv4/IPv6/MAC)")
		problemDetail := util.GetProblemDetail("UE address identifiers are all empty (IPv4/IPv6/MAC)", util.ERROR_REQUEST_PARAMETERS)
		return nil, "", problemDetail
	}
	if ascReqData.Get().AfRoutReq != nil && ascReqData.Get().GetDnn() == "" {
		logger.PolicyAuthorizationlog.Errorw("DNN missing when AF Routing Requirement is provided")
		problemDetail := util.GetProblemDetail("DNN shall be present", util.ERROR_REQUEST_PARAMETERS)
		return nil, "", problemDetail
	}
	var smPolicy *pcfContext.UeSmPolicyData
	if tempSmPolicy, err := pcfSelf.SessionBinding(ascReqData.Get()); err != nil {
		problemDetail := util.GetProblemDetail(fmt.Sprintf("Session Binding failed[%s]",
			err.Error()), util.PDU_SESSION_NOT_AVAILABLE)
		return nil, "", problemDetail
	} else {
		smPolicy = tempSmPolicy
	}
	logger.PolicyAuthorizationlog.Infow("Session binding created", "ue_ipv4", ascReqData.Get().GetUeIpv4(), "ue_ipv6", ascReqData.Get().GetUeIpv6(), "ue_mac", ascReqData.Get().GetUeMac())
	// A new voice or video session replaces any earlier one on this PDU session. A call that
	// ended without a termination from the AF (a lost BYE, a dropped radio link) would otherwise
	// leave its GBR PCC rules installed, and they pile up until a modification is too large for
	// the UE to accept.
	if carriesVoiceOrVideo(ascReqData.Get().GetMedComponents()) {
		purgeVoiceAppSessions(smPolicy)
	}
	ue := smPolicy.PcfUe
	updateSMpolicy := false

	var requestSuppFeat *pcfContext.SupportedFeature
	if tempRequestSuppFeat, err := pcfContext.NewSupportedFeature(ascReqData.Get().SuppFeat); err != nil {
		logger.PolicyAuthorizationlog.Errorw("Post app sess ctx procedure failed", "error", err)
	} else {
		requestSuppFeat = tempRequestSuppFeat
	}

	pcfSuppFeats := pcfSelf.PcfSuppFeats[models.SERVICENAME_NPCF_POLICYAUTHORIZATION]
	request, err := (&pcfSuppFeats).NegotiateWith(requestSuppFeat)
	if err != nil {
		logger.PolicyAuthorizationlog.Errorw("Post app sess ctx procedure failed", "error", err)
	}
	nSuppFeat := request.String()
	// InfluenceOnTrafficRouting = 1 in 29514 &  Traffic Steering Control support = 1 in 29512
	traffRoutSupp := util.CheckSuppFeat(nSuppFeat, 1) && util.CheckSuppFeat(smPolicy.PolicyDecision.GetSuppFeat(), 1)
	relatedPccRuleIds := make(map[string]string)
	logger.PolicyAuthorizationlog.Infow("Supported features negotiated", "features", nSuppFeat)
	logger.PolicyAuthorizationlog.Infow("Traffic routing supported", "supported", traffRoutSupp)

	if ascReqData.Get().MedComponents != nil {
		// Handle Pcc rules
		var arp int32 = 1
		maxPrecedence := getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
		logger.PolicyAuthorizationlog.Infow("Processing the media components of the request", "count", len(ascReqData.Get().GetMedComponents()))
		for _, medComp := range ascReqData.Get().GetMedComponents() {
			var pccRule *models.PccRule
			var appID string
			var routeReq *models.AfRoutingRequirement
			var5qi := mediaComponent5qi(ascReqData.Get(), &medComp)
			logger.PolicyAuthorizationlog.Infow("Processing a media component", "media_component", medComp.GetMedCompN())
			if medComp.MedSubComps != nil {
				logger.PolicyAuthorizationlog.Infow("Handling a media component", "media_component", medComp.MedCompN, "sub_components", len(medComp.GetMedSubComps()))
				var allFlowInfos []models.FlowInformation
				var medSubCompsList []models.MediaSubComponent
				for _, medSubComp := range medComp.GetMedSubComps() {
					logger.PolicyAuthorizationlog.Debugw("Extracting FlowInfos", "f_num", medSubComp.GetFNum())

					if flowInfos, err := getFlowInfos(&medSubComp); err != nil {
						logger.PolicyAuthorizationlog.Errorw("Failed to get FlowInfos", "f_num", medSubComp.GetFNum(), "error", err)
						problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
						return nil, "", problemDetail
					} else {
						allFlowInfos = append(allFlowInfos, flowInfos...)
						medSubCompsList = append(medSubCompsList, medSubComp)
					}
				}
				if tempPccRule, problemDetail := handleCombinedMediaSubComponents(smPolicy, &medComp, medSubCompsList, var5qi, allFlowInfos); problemDetail != nil {
					return nil, "", problemDetail
				} else {
					pccRule = tempPccRule
				}
				for _, medSubComp := range medSubCompsList {
					key := fmt.Sprintf("%d-%d", medComp.MedCompN, medSubComp.FNum)
					relatedPccRuleIds[key] = pccRule.PccRuleId
					logger.PolicyAuthorizationlog.Debugw("Mapped PCC Rule ID to MediaSubComp Key", "pcc_rule", pccRule.GetPccRuleId(), "key", key)
				}
				updateSMpolicy = true
				maxPrecedence = getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
				continue
			} else if medComp.GetAfAppId() != "" {
				appID = medComp.GetAfAppId()
				routeReq = medComp.AfRoutReq
				logger.PolicyAuthorizationlog.Debugw("Using AF App ID and RouteReq from Media Component", "app_id", appID, "route_req", tossilog.Lazy(routeReq), "med_comp_n", medComp.GetMedCompN())
			} else if ascReqData.Get().GetAfAppId() != "" {
				appID = ascReqData.Get().GetAfAppId()
				routeReq = ascReqData.Get().AfRoutReq
				logger.PolicyAuthorizationlog.Debugw("Using AF App ID and RouteReq from AppSessionContext", "app_id", appID, "route_req", tossilog.Lazy(routeReq))
			} else {
				logger.PolicyAuthorizationlog.Warnw("Media component with neither sub-components nor an AF application ID", "media_component", medComp.GetMedCompN())
				problemDetail := util.GetProblemDetail("Media Component needs flows of subComp or afAppId",
					util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				return nil, "", problemDetail
			}
			// Find pccRule by AfAppId, otherwise create a new pcc rule
			logger.PolicyAuthorizationlog.Debugw("AfAppId", "af_app_id", appID)
			_, existingPccRule, found := util.GetPccRuleByAfAppId(smPolicy.PolicyDecision.PccRules, appID)
			if !found {
				logger.PolicyAuthorizationlog.Infow("No PCC rule for this application: creating one", "app_id", appID)
				maxExisting := getMaxPccRuleIdNum(smPolicy.PolicyDecision.PccRules)
				if smPolicy.PccRuleIdGenarator <= maxExisting {
					smPolicy.PccRuleIdGenarator = maxExisting + 1
				}
				pccRule = util.CreatePccRule(smPolicy.PccRuleIdGenarator, maxPrecedence+1, nil, appID)

				// Set QoS Data
				// TODO: use real ARP
				qosData := util.CreateQosData(smPolicy.PccRuleIdGenarator, var5qi, arpFor(var5qi, arp))
				logger.PolicyAuthorizationlog.Debugw("Created QoS Data, 5QI", "qos_id", qosData.GetQosId(), "qi", qosData.GetVar5qi(), "arp", qosData.Arp.GetPriorityLevel())

				if util.IsGBR5QI(var5qi) {
					// update QoS Data according to request BitRate
					var ul, dl bool
					qosData, ul, dl = updateQosInMedComp(qosData, &medComp)
					logger.PolicyAuthorizationlog.Debugw("Updated QoS Bitrate, UL changed, DL changed", "qos_id", qosData.GetQosId(), "ul", tossilog.Lazy(ul), "dl", tossilog.Lazy(dl))

					if problemDetails := modifyRemainBitRate(smPolicy, &qosData, ul, dl); problemDetails != nil {
						logger.PolicyAuthorizationlog.Errorw("Failed to modify remaining bitrate", "problem_details", tossilog.Text(problemDetails))
						return nil, "", problemDetails
					}
				}
				util.SetPccRuleRelatedData(smPolicy.PolicyDecision, pccRule, nil, &qosData, nil, nil)
				logger.PolicyAuthorizationlog.Debugw("Set PCC Rule Related Data", "rule_id", pccRule.GetPccRuleId())

				smPolicy.PccRuleIdGenarator++
				maxPrecedence++
				logger.PolicyAuthorizationlog.Debugw("New PCC Rule created", "rule_id", pccRule.GetPccRuleId(), "app_id", appID, "qos_id", qosData.GetQosId())
			} else {
				pccRule = &existingPccRule
				logger.PolicyAuthorizationlog.Debugw("Found existing PCC Rule", "app_id", appID, "rule_id", pccRule.GetPccRuleId())
				// update pccRule's qos
				for _, qosID := range pccRule.RefQosData {
					if smPolicy.PolicyDecision.QosDecs != nil {
						if qosData, ok := (*smPolicy.PolicyDecision.QosDecs)[qosID]; ok {
							logger.PolicyAuthorizationlog.Debugw("Evaluating existing QoS Data for update", "qos_id", qosData.GetQosId(), "var5_qi", qosData.GetVar5qi())
							if qosData.GetVar5qi() == var5qi && qosData.GetVar5qi() <= 4 {
								var ul, dl bool
								qosData, ul, dl = updateQosInMedComp((*smPolicy.PolicyDecision.QosDecs)[qosID], &medComp)
								logger.PolicyAuthorizationlog.Infow("QoS change accepted", "qos_id", qosData.GetQosId(), "ul_changed", ul, "dl_changed", dl)
								if problemDetails := modifyRemainBitRate(smPolicy, &qosData, ul, dl); problemDetails != nil {
									logger.PolicyAuthorizationlog.Errorw("Failed to modify remaining bitrate during QoS update", "problem_details", tossilog.Text(problemDetails))
									return nil, "", problemDetails
								}
								(*smPolicy.PolicyDecision.QosDecs)[qosData.GetQosId()] = qosData
								logger.PolicyAuthorizationlog.Debugw("QoS Data updated", "qos_id", qosData.GetQosId())
							}
						}
					} else {
						logger.PolicyAuthorizationlog.Errorw("SmPolicy.PolicyDecision.QosDecs is nil")
						problemDetail := util.GetProblemDetail("smPolicy.PolicyDecision.QosDecs is nil", util.PDU_SESSION_NOT_AVAILABLE)
						return nil, "", problemDetail
					}
				}
			}
			// Initial provisioning of traffic routing information
			if traffRoutSupp {
				pccRule = provisioningOfTrafficRoutingInfo(smPolicy, appID, routeReq, medComp.GetFStatus())
			}
			key := fmt.Sprintf("%d", medComp.MedCompN)
			relatedPccRuleIds[key] = pccRule.PccRuleId
			updateSMpolicy = true
		}
	} else if ascReqData.Get().GetAfAppId() != "" {
		// Initial provisioning of traffic routing information
		if ascReqData.Get().AfRoutReq != nil && traffRoutSupp {
			logger.PolicyAuthorizationlog.Infow("AF asks to steer traffic routing", "app_id", ascReqData.Get().GetAfAppId())
			pccRule := provisioningOfTrafficRoutingInfo(smPolicy, ascReqData.Get().GetAfAppId(), ascReqData.Get().AfRoutReq, "")
			key := fmt.Sprintf("appID-%s", ascReqData.Get().GetAfAppId())
			relatedPccRuleIds[key] = pccRule.PccRuleId
			updateSMpolicy = true
		} else {
			problemDetail := util.GetProblemDetail("Traffic routing not supported", util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			return nil, "", problemDetail
		}
	} else {
		problemDetail := util.GetProblemDetail("AF Request need AfAppId or Media Component to match Service Data Flow",
			util.ERROR_REQUEST_PARAMETERS)
		return nil, "", problemDetail
	}

	// Event Subscription
	eventSubs := make(map[models.AfEventPcf]models.AfNotifMethod)
	if ascReqData.Get().EvSubsc != nil {
		for _, subs := range ascReqData.Get().GetEvSubsc().Events {
			if subs.GetNotifMethod() == "" {
				// default value "EVENT_DETECTION"
				subs.NotifMethod = models.AFNOTIFMETHOD_EVENT_DETECTION.Ptr()
				logger.PolicyAuthorizationlog.Infow("AF event has no notification method: using the default", "af_event", subs.Event, "notif_method", subs.NotifMethod)
			}
			eventSubs[subs.GetEvent()] = *subs.NotifMethod
			logger.PolicyAuthorizationlog.Infow("AF event subscribed", "af_event", subs.Event, "notif_method", subs.NotifMethod)
			var trig models.PolicyControlRequestTrigger
			switch subs.Event {
			case models.AFEVENTPCF_ACCESS_TYPE_CHANGE:
				trig = models.POLICYCONTROLREQUESTTRIGGER_AC_TY_CH
			// case models.AFEVENTPCF_FAILED_RESOURCES_ALLOCATION:
			// 	// Subscription to Service Data Flow Deactivation
			// 	trig = models.POLICYCONTROLREQUESTTRIGGER_RES_RELEASE
			case models.AFEVENTPCF_PLMN_CHG:
				trig = models.POLICYCONTROLREQUESTTRIGGER_PLMN_CH
			case models.AFEVENTPCF_QOS_NOTIF:
				// Subscriptions to Service Data Flow QoS notification control
				for _, pccRuleID := range relatedPccRuleIds {
					pccRule := smPolicy.PolicyDecision.PccRules[pccRuleID]
					for _, qosID := range pccRule.RefQosData {
						if smPolicy.PolicyDecision.QosDecs != nil {
							if qosData, ok := (*smPolicy.PolicyDecision.QosDecs)[qosID]; ok {
								qosData.Qnc = openapi.PtrBool(true)
								(*smPolicy.PolicyDecision.QosDecs)[qosID] = qosData
							} else {
								logger.PolicyAuthorizationlog.Warnw("QoS data reference not found in the policy decision", "qos_data", qosID)
							}
						}
					}
				}
				trig = models.POLICYCONTROLREQUESTTRIGGER_QOS_NOTIF
			case models.AFEVENTPCF_SUCCESSFUL_RESOURCES_ALLOCATION:
				// Subscription to resources allocation outcome
				trig = models.POLICYCONTROLREQUESTTRIGGER_SUCC_RES_ALLO
			case models.AFEVENTPCF_USAGE_REPORT:
				trig = models.POLICYCONTROLREQUESTTRIGGER_US_RE
			default:
				logger.PolicyAuthorizationlog.Warnw("Unknown AF event skipped", "af_event", subs.Event)
				continue
			}

			// Check and append trigger
			if !util.CheckPolicyControlReqTrig(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig) {
				smPolicy.PolicyDecision.PolicyCtrlReqTriggers = append(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig)
				updateSMpolicy = true
			} else {
				logger.PolicyAuthorizationlog.Infow("Policy trigger already set: not added again", "trigger", trig)
			}
		}
	} else {
		logger.PolicyAuthorizationlog.Infow("No AF event subscriptions in the request")
	}

	// Initial provisioning of sponsored connectivity information
	if ascReqData.Get().GetAspId() != "" && ascReqData.Get().GetSponId() != "" {
		// SponsoredConnectivity = 2 in 29514 &  SponsoredConnectivity support = 12 in 29512
		logger.PolicyAuthorizationlog.Infow("Sponsored connectivity requested", "asp_id", ascReqData.Get().GetAspId(), "sponsor_id", ascReqData.Get().GetSponId())
		supp := util.CheckSuppFeat(nSuppFeat, 2) && util.CheckSuppFeat(smPolicy.PolicyDecision.GetSuppFeat(), 12)
		if !supp {
			problemDetail := util.GetProblemDetail("Sponsored Connectivity not supported", util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			logger.PolicyAuthorizationlog.Errorw("Sponsored Connectivity not supported by UE or Policy Decision")
			return nil, "", problemDetail
		}
		umID := util.GetUmId(ascReqData.Get().GetAspId(), ascReqData.Get().GetSponId())
		var umData *models.UsageMonitoringData
		var threshold *models.UsageThreshold
		if ascReqData.Get().EvSubsc != nil {
			threshold = ascReqData.Get().GetEvSubsc().UsgThres
		}
		if tempUmData, err := extractUmData(umID, eventSubs, threshold); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			logger.PolicyAuthorizationlog.Errorw("Error extracting UsageMonitoringData", "usage_monitoring_data", err)
			return nil, "", problemDetail
		} else {
			umData = tempUmData
		}
		if err := handleSponsoredConnectivityInformation(smPolicy, relatedPccRuleIds, ascReqData.Get().GetAspId(),
			ascReqData.Get().GetSponId(), ascReqData.Get().GetSponStatus(), umData, &updateSMpolicy); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			logger.PolicyAuthorizationlog.Errorw("Failed to handle Sponsored Connectivity", "error", err)
			return nil, "", problemDetail
		}
	}

	// Allocate App Session Id
	appSessID := ue.AllocUeAppSessionId(pcfSelf)
	ascRespData := models.AppSessionContextRespData{
		SuppFeat: openapi.PtrString(nSuppFeat),
	}
	appSessCtx.SetAscRespData(ascRespData)
	// Associate App Session to SMPolicy
	smPolicy.AddAppSession(appSessID)
	data := pcfContext.AppSessionData{
		AppSessionId:      appSessID,
		AppSessionContext: appSessCtx,
		SmPolicyData:      smPolicy,
	}
	logger.PolicyAuthorizationlog.Infow("Application session created or updated", "app_session_id", appSessID)
	logger.PolicyAuthorizationlog.Debugw("AppSession Context", "app_sess_ctx", tossilog.Lazy(appSessCtx))
	logger.PolicyAuthorizationlog.Debugw("Sm Policy associated", "app_session", appSessID, "sm_policy", tossilog.Lazy(smPolicy))
	if len(relatedPccRuleIds) > 0 {
		data.RelatedPccRuleIds = relatedPccRuleIds
		data.PccRuleIdMapToCompId = reverseStringMap(relatedPccRuleIds)
		logger.PolicyAuthorizationlog.Debugw("relatedPccRuleIds", "value", relatedPccRuleIds)
		logger.PolicyAuthorizationlog.Debugw("PccRuleIdMapToCompId", "value", data.PccRuleIdMapToCompId)
	}

	evsNotif := models.EventsNotification{}
	// Set Event Subsciption related Data
	if len(eventSubs) > 0 {
		data.Events = eventSubs
		data.EventUri = ascReqData.Get().EvSubsc.GetNotifUri()
		logger.PolicyAuthorizationlog.Debugw("Registered Evt Sub for App Session ID-NotifUri", "app_sess_id", appSessID, "event_uri", data.EventUri)
		if _, exist := eventSubs[models.AFEVENTPCF_PLMN_CHG]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_PLMN_CHG,
			}
			evsNotif.EvNotifs = append(evsNotif.EvNotifs, afNotif)
			plmnID := smPolicy.PolicyContext.ServingNetwork
			if plmnID != nil {
				evsNotif.PlmnId = models.NewPlmnIdNid(plmnID.Mcc, plmnID.Mnc)
				logger.PolicyAuthorizationlog.Debugw("PLMN ID set in Event Notification", "mcc", plmnID.Mcc, "mnc", plmnID.Mnc)
			}
		}
		if _, exist := eventSubs[models.AFEVENTPCF_ACCESS_TYPE_CHANGE]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_ACCESS_TYPE_CHANGE,
			}
			evsNotif.EvNotifs = append(evsNotif.EvNotifs, afNotif)
			evsNotif.AccessType = smPolicy.PolicyContext.AccessType
			evsNotif.RatType = smPolicy.PolicyContext.RatType
		}
		logger.PolicyAuthorizationlog.Debugw("AccessType and RatType set for ACCESS_TYPE_CHANGE")
	}
	if evsNotif.EvNotifs == nil {
		appSessCtx.EvsNotif = nil
		logger.PolicyAuthorizationlog.Debugw("No event notifications to include in App Session Context")
	} else {
		appSessCtx.SetEvsNotif(evsNotif)
	}
	pcfSelf.AppSessionPool.Store(appSessID, &data)
	locationHeader := util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSessID)
	logger.PolicyAuthorizationlog.Infow("Application session created", "app_session_id", appSessID)

	// Send Notification to SMF
	if updateSMpolicy {
		filteredDecision := buildRelatedSmPolicyDecision(smPolicy.PolicyDecision, relatedPccRuleIds)
		smPolicyID := fmt.Sprintf("%s-%d", ue.Supi, smPolicy.PolicyContext.PduSessionId)
		notification := models.SmPolicyNotification{
			ResourceUri:      openapi.PtrString(util.GetResourceUri(models.SERVICENAME_NPCF_SMPOLICYCONTROL, smPolicyID)),
			SmPolicyDecision: filteredDecision,
		}
		logger.PolicyAuthorizationlog.Debugw("smPolicyDecision data", "decision", filteredDecision)
		notifyevent.DispatchSendSMPolicyUpdateNotifyEvent(smPolicy.PolicyContext.NotificationUri, &notification)
	}
	return appSessCtx, locationHeader, nil
}

func handleCombinedMediaSubComponents(
	smPolicy *pcfContext.UeSmPolicyData,
	medComp *models.MediaComponent,
	medSubComps []models.MediaSubComponent,
	var5qi int32,
	flowInfos []models.FlowInformation,
) (*models.PccRule, *models.ProblemDetails) {
	/* //Below section used for debug purpose
	// Print all existing PCC Rule IDs before creating new ones
	for id, rule := range smPolicy.PolicyDecision.PccRules {
		logger.PolicyAuthorizationlog.Debugw("Existing PCC Rule ID", "id", id)

		// Print FlowDescriptions so you can identify IMS vs Internet
		for _, fi := range rule.FlowInfos {
			logger.PolicyAuthorizationlog.Debugw("FlowDescription", "flow_description", fi.GetFlowDescription())
		}

		// Print Qos IDs linked to this PCC Rule
		if len(rule.RefQosData) > 0 {
			if smPolicy.PolicyDecision.QosDecs == nil {
				logger.PolicyAuthorizationlog.Warnw("PCC rule refers to QoS data but there are no QoS decisions", "pcc_rule", id)
			} else {
				for _, qosRef := range rule.RefQosData {
					qosData, ok := (*smPolicy.PolicyDecision.QosDecs)[qosRef]
					if ok {
						logger.PolicyAuthorizationlog.Debugw("QosData ID", "qos_id", qosData.GetQosId())
					} else {
						logger.PolicyAuthorizationlog.Warnw("QoS data reference not found", "qos_data", qosRef)
					}
				}
			}
		}
	}
	*/

	// Step 1: Try to find an existing PCC Rule that matches the given FlowInfos
	_, existingPccRule, found := util.GetPccRuleByFlowInfos(smPolicy.PolicyDecision.PccRules, flowInfos)
	var pccRule *models.PccRule
	// ----------------------------------------------------------------
	// Step 2: If no existing PCC Rule found, create a new one
	// ----------------------------------------------------------------
	if !found {
		logger.PolicyAuthorizationlog.Infow("No PCC rule matches these flows: creating one")
		// Ensure PCC Rule ID generator is ahead of any existing PCC Rule ID
		maxExisting := getMaxPccRuleIdNum(smPolicy.PolicyDecision.PccRules)
		if smPolicy.PccRuleIdGenarator <= maxExisting {
			smPolicy.PccRuleIdGenarator = maxExisting + 1
		}
		// Determine max precedence among existing PCC Rules
		maxPrecedence := getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
		// Create new PCC Rule (TS 29.214: QoS and PCC Rule handling)
		pccRule = util.CreatePccRule(smPolicy.PccRuleIdGenarator, maxPrecedence+1, nil, "")
		logger.PolicyAuthorizationlog.Infow("PCC rule created", "pcc_rule", pccRule.GetPccRuleId())
		qosData := util.CreateQosData(smPolicy.PccRuleIdGenarator, var5qi, arpFor(var5qi, util.ArpPriorityAppSession))
		qosData.Arp.SetPreemptCap(models.PREEMPTIONCAPABILITY_MAY_PREEMPT)
		qosData.Arp.SetPreemptVuln(models.PREEMPTIONVULNERABILITY_NOT_PREEMPTABLE)
		logger.PolicyAuthorizationlog.Infow("QoS data created", "qos_data", qosData.GetQosId(), "5qi", var5qi)

		// GBR flows (TS 23.501 table 5.7.4-1, mission critical voice too): QoS bit rates from the media subcomponents
		if util.IsGBR5QI(var5qi) {
			var finalUL, finalDL bool
			for _, medSubComp := range medSubComps {
				if medSubComp.GetFStatus() == models.FLOWSTATUS_REMOVED {
					continue
				}
				var ul, dl bool
				qosData, ul, dl = updateQosInMedSubComp(&qosData, medComp, &medSubComp)
				finalUL = finalUL || ul
				finalDL = finalDL || dl
			}
			if problemDetails := modifyRemainBitRate(smPolicy, &qosData, finalUL, finalDL); problemDetails != nil {
				return nil, problemDetails
			}
		}

		// Assign Packet Filter IDs to FlowInfos and map them to PCC Rule
		for i := range flowInfos {
			flowInfos[i].SetPackFiltId(util.GetPackFiltId(smPolicy.PackFiltIdGenarator))
			smPolicy.PackFiltMapToPccRuleId[flowInfos[i].GetPackFiltId()] = pccRule.PccRuleId
			logger.PolicyAuthorizationlog.Debugw("Assigned PackFiltId to PCC Rule ID", "pack_filt_id", flowInfos[i].GetPackFiltId(), "pcc_rule", pccRule.GetPccRuleId())
			smPolicy.PackFiltIdGenarator++
		}
		pccRule.FlowInfos = flowInfos
		flowStatus := medComp.GetFStatus()
		for _, sc := range medSubComps {
			st := sc.GetFStatus()
			if st == "" {
				continue
			}
			flowStatus = st
			if st != models.FLOWSTATUS_REMOVED {
				break
			}
		}
		tcData := util.CreateTcData(smPolicy.PccRuleIdGenarator, "", flowStatus)
		util.SetPccRuleRelatedData(smPolicy.PolicyDecision, pccRule, tcData, &qosData, nil, nil)
		smPolicy.PccRuleIdGenarator++
		logger.PolicyAuthorizationlog.Debugw("Pcc Rule ID", "pcc_rule", pccRule.GetPccRuleId())
	} else {
		// ----------------------------------------------------------------
		// Step 3 : Existing PCC Rule found, merge new flows and update if needed
		// ----------------------------------------------------------------
		pccRule = &existingPccRule
		logger.PolicyAuthorizationlog.Infow("Existing PCC rule found", "pcc_rule", pccRule.GetPccRuleId())

		if len(pccRule.RefQosData) > 0 {
			if smPolicy.PolicyDecision.QosDecs == nil {
				logger.PolicyAuthorizationlog.Warnw("Existing PCC rule refers to QoS data but there are no QoS decisions", "pcc_rule", pccRule.GetPccRuleId())
			} else {
				for _, qosRef := range pccRule.RefQosData {
					if qosData, ok := (*smPolicy.PolicyDecision.QosDecs)[qosRef]; ok {
						logger.PolicyAuthorizationlog.Debugw("Existing PCC Rule has QosData ID", "pcc_rule", pccRule.GetPccRuleId(), "qos_id", qosData.GetQosId())
					} else {
						logger.PolicyAuthorizationlog.Warnw("QoS data of an existing PCC rule is missing from the QoS decisions", "pcc_rule", pccRule.GetPccRuleId(), "qos_data", qosRef)
					}
				}
			}
		} else {
			logger.PolicyAuthorizationlog.Infow("Existing PCC rule has no QoS data references", "pcc_rule", pccRule.GetPccRuleId())
		}

		// Merge new flows (FlowInfos) into the existing PCC Rule if not already present
		for _, nf := range flowInfos {
			found := false
			for _, ef := range pccRule.FlowInfos {
				if ef.GetFlowDescription() == nf.GetFlowDescription() {
					found = true
					break
				}
			}
			if !found {
				nf.SetPackFiltId(util.GetPackFiltId(smPolicy.PackFiltIdGenarator))
				smPolicy.PackFiltMapToPccRuleId[nf.GetPackFiltId()] = pccRule.PccRuleId
				smPolicy.PackFiltIdGenarator++
				pccRule.FlowInfos = append(pccRule.FlowInfos, nf)
			}
		}
	}

	smPolicy.PolicyDecision.PccRules[pccRule.GetPccRuleId()] = *pccRule
	logger.PolicyAuthorizationlog.Debugw("Pcc Rule ID stored successfully in PolicyDecision", "pcc_rule", pccRule.GetPccRuleId())
	logger.PolicyAuthorizationlog.Debugw("Final PCC Rule Snapshot for ID", "pcc_rule", pccRule.GetPccRuleId())
	logger.PolicyAuthorizationlog.Debugw("Precedence", "precedence", pccRule.GetPrecedence())
	for _, fi := range pccRule.FlowInfos {
		logger.PolicyAuthorizationlog.Debugw("FlowDescription", "flow_description", fi.GetFlowDescription(), "pack_filt_id", fi.GetPackFiltId())
	}
	logger.PolicyAuthorizationlog.Debugw("RefQosData")
	for _, qosRef := range pccRule.RefQosData {
		qosData, ok := smPolicy.PolicyDecision.GetQosDecs()[qosRef]
		if ok {
			logger.PolicyAuthorizationlog.Debugw("QosId, 5QI", "qos_id", qosData.GetQosId(), "qi", qosData.GetVar5qi())
		} else {
			logger.PolicyAuthorizationlog.Warnw("QoS data reference not found", "qos_data", qosRef)
		}
	}
	logger.PolicyAuthorizationlog.Debugw("pcc rule full snapshot", "pccRuleId", pccRule.GetPccRuleId(), "pccRule", pccRule)
	return pccRule, nil
}

func buildRelatedSmPolicyDecision(
	policyDecision *models.SmPolicyDecision,
	relatedPccRuleIds map[string]string,
) *models.SmPolicyDecision {
	if policyDecision == nil || len(relatedPccRuleIds) == 0 {
		return policyDecision
	}

	filteredDecision := *policyDecision
	pccRules := make(map[string]models.PccRule)
	qosDecs := make(map[string]models.QosData)
	traffContDecs := make(map[string]models.TrafficControlData)
	chgDecs := make(map[string]models.ChargingData)
	umDecs := make(map[string]models.UsageMonitoringData)

	for _, pccRuleID := range relatedPccRuleIds {
		pccRule, ok := policyDecision.PccRules[pccRuleID]
		if !ok {
			continue
		}
		pccRules[pccRuleID] = pccRule

		if policyDecision.QosDecs != nil {
			for _, qosID := range pccRule.RefQosData {
				if qos, ok := (*policyDecision.QosDecs)[qosID]; ok {
					qosDecs[qosID] = qos
				}
			}
		}
		if policyDecision.TraffContDecs != nil {
			for _, tcID := range pccRule.RefTcData {
				if tc, ok := (*policyDecision.TraffContDecs)[tcID]; ok {
					traffContDecs[tcID] = tc
				}
			}
		}
		for _, chgID := range pccRule.RefChgData {
			if chg, ok := policyDecision.ChgDecs[chgID]; ok {
				chgDecs[chgID] = chg
			}
		}
		for _, umID := range pccRule.RefUmData {
			if um, ok := policyDecision.UmDecs[umID]; ok {
				umDecs[umID] = um
			}
		}
	}

	filteredDecision.PccRules = pccRules
	if len(qosDecs) > 0 {
		filteredDecision.QosDecs = &qosDecs
	} else {
		filteredDecision.QosDecs = nil
	}
	if len(traffContDecs) > 0 {
		filteredDecision.TraffContDecs = &traffContDecs
	} else {
		filteredDecision.TraffContDecs = nil
	}
	if len(chgDecs) > 0 {
		filteredDecision.ChgDecs = chgDecs
	} else {
		filteredDecision.ChgDecs = nil
	}
	if len(umDecs) > 0 {
		filteredDecision.UmDecs = umDecs
	} else {
		filteredDecision.UmDecs = nil
	}

	return &filteredDecision
}

// HandleDeleteAppSession - Deletes an existing Individual Application Session Context
func HandleDeleteAppSessionContext(request *httpwrapper.Request) *httpwrapper.Response {
	eventsSubscReqData := request.Body.(*models.EventsSubscReqData)
	appSessID := request.Params["appSessionId"]
	logger.PolicyAuthorizationlog.Infow("Application session delete request received", "app_session_id", appSessID)

	problemDetails := DeleteAppSessionContextProcedure(appSessID, eventsSubscReqData)
	if problemDetails == nil {
		stats.IncrementPcfPolicyAuthorizationStats("delete", "application_sessions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusNoContent, nil, nil)
	} else {
		stats.IncrementPcfPolicyAuthorizationStats("delete", "application_sessions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
}

func DeleteAppSessionContextProcedure(appSessID string,
	eventsSubscReqData *models.EventsSubscReqData,
) *models.ProblemDetails {
	pcfSelf := pcfContext.PCF_Self()
	var appSession *pcfContext.AppSessionData
	if val, ok := pcfSelf.AppSessionPool.Load(appSessID); ok {
		appSession = val.(*pcfContext.AppSessionData)
	}
	if appSession == nil {
		problemDetail := util.GetProblemDetail("can't find app session", util.APPLICATION_SESSION_CONTEXT_NOT_FOUND)
		return problemDetail
	}
	if eventsSubscReqData != nil {
		logger.PolicyAuthorizationlog.Warnw("Deleting an application session that has an event subscription is not supported")
	}
	// Remove related pcc rule resource
	smPolicy := appSession.SmPolicyData
	deleted := &models.SmPolicyDecision{}
	removed := map[string]bool{}
	for _, pccRuleID := range appSession.RelatedPccRuleIds {
		// Sub-components of one media component share a PCC rule.
		if removed[pccRuleID] {
			continue
		}
		removed[pccRuleID] = true
		if err := smPolicy.RemovePccRule(pccRuleID, deleted); err != nil {
			logger.PolicyAuthorizationlog.Warnw("Delete app session context procedure failed", "error", err)
		}
	}

	smPolicy.RemoveAppSession(appSessID)

	logger.PolicyAuthorizationlog.Infow("Application session deleted", "app_session_id", appSessID)

	// TODO: AccUsageReport
	// if appSession.AccUsage != nil {

	// 	resp := models.AppSessionContext{
	// 		EvsNotif: &models.EventsNotification{
	// 			UsgRep: appSession.AccUsage,
	// 		},
	// 	}
	// 	message.SendHttpResponseMessage(httpChannel, nil, http.StatusOK, resp)
	// } else {
	// }

	pcfSelf.AppSessionPool.Delete(appSessID)

	smPolicy.ArrangeExistEventSubscription()

	// Notify SMF About Pcc Rule moval
	smPolicyID := fmt.Sprintf("%s-%d", smPolicy.PcfUe.Supi, smPolicy.PolicyContext.PduSessionId)
	notification := models.SmPolicyNotification{
		ResourceUri:      openapi.PtrString(util.GetResourceUri(models.SERVICENAME_NPCF_SMPOLICYCONTROL, smPolicyID)),
		SmPolicyDecision: withDeletions(smPolicy.PolicyDecision, deleted),
	}
	notifyevent.DispatchSendSMPolicyUpdateNotifyEvent(smPolicy.PolicyContext.NotificationUri, &notification)
	logger.PolicyAuthorizationlog.Debugw("Send SM Policy Update Notification", "sm_policy_id", smPolicyID)
	return nil
}

// HandleGetAppSession - Reads an existing Individual Application Session Context
func HandleGetAppSessionContext(request *httpwrapper.Request) *httpwrapper.Response {
	appSessID := request.Params["appSessionId"]
	logger.PolicyAuthorizationlog.Infow("Application session read request received", "app_session_id", appSessID)

	problemDetails, response := GetAppSessionContextProcedure(appSessID)
	if problemDetails == nil {
		stats.IncrementPcfPolicyAuthorizationStats("get", "application_sessions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusOK, nil, response)
	} else {
		stats.IncrementPcfPolicyAuthorizationStats("get", "application_sessions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
}

func GetAppSessionContextProcedure(appSessID string) (*models.ProblemDetails, *models.AppSessionContext) {
	pcfSelf := pcfContext.PCF_Self()

	var appSession *pcfContext.AppSessionData
	if val, ok := pcfSelf.AppSessionPool.Load(appSessID); ok {
		appSession = val.(*pcfContext.AppSessionData)
	}
	if appSession == nil {
		problemDetail := util.GetProblemDetail("can't find app session", util.APPLICATION_SESSION_CONTEXT_NOT_FOUND)
		return problemDetail, nil
	}
	logger.PolicyAuthorizationlog.Debugw("App Session Id Get", "app_sess_id", appSessID)
	return nil, appSession.AppSessionContext
}

// HandleModAppSession - Modifies an existing Individual Application Session Context
func HandleModAppSessionContext(request *httpwrapper.Request) *httpwrapper.Response {
	appSessID := request.Params["appSessionId"]
	ascUpdateData := request.Body.(models.AppSessionContextUpdateData)
	logger.PolicyAuthorizationlog.Infow("Application session update request received", "app_session_id", appSessID)

	problemDetails, response := ModAppSessionContextProcedure(appSessID, ascUpdateData)
	if problemDetails == nil {
		stats.IncrementPcfPolicyAuthorizationStats("update", "application_sessions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusOK, nil, response)
	} else {
		stats.IncrementPcfPolicyAuthorizationStats("update", "application_sessions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
}

func ModAppSessionContextProcedure(appSessID string,
	ascUpdateData models.AppSessionContextUpdateData,
) (*models.ProblemDetails, *models.AppSessionContext) {
	pcfSelf := pcfContext.PCF_Self()
	var appSession *pcfContext.AppSessionData
	if val, ok := pcfSelf.AppSessionPool.Load(appSessID); ok {
		appSession = val.(*pcfContext.AppSessionData)
	}
	if appSession == nil {
		problemDetail := util.GetProblemDetail("can't find app session", util.APPLICATION_SESSION_CONTEXT_NOT_FOUND)
		return problemDetail, nil
	}
	appSessCtx := appSession.AppSessionContext
	if ascUpdateData.GetBdtRefId() != "" {
		appSessCtx.AscReqData.Get().BdtRefId = ascUpdateData.BdtRefId
		if err := handleBDTPolicyInd(pcfSelf, appSessCtx); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.ERROR_REQUEST_PARAMETERS)
			return problemDetail, nil
		}
		logger.PolicyAuthorizationlog.Debugw("App session Id Updated", "app_sess_id", appSessID)
		return nil, appSessCtx
	}
	smPolicy := appSession.SmPolicyData
	if smPolicy == nil {
		problemDetail := util.GetProblemDetail("Can't find related PDU Session", util.REQUESTED_SERVICE_NOT_AUTHORIZED)
		return problemDetail, nil
	}
	// InfluenceOnTrafficRouting = 1 in 29514 &  Traffic Steering Control support = 1 in 29512
	traffRoutSupp := util.CheckSuppFeat(appSessCtx.AscRespData.GetSuppFeat(),
		1) && util.CheckSuppFeat(smPolicy.PolicyDecision.GetSuppFeat(), 1)
	relatedPccRuleIds := make(map[string]string)
	// Event Subscription
	eventSubs := make(map[models.AfEventPcf]models.AfNotifMethod)
	updateSMpolicy := false
	deleted := &models.SmPolicyDecision{}

	if ascUpdateData.MedComponents != nil {
		maxPrecedence := getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
		for compN, medCompRm := range *ascUpdateData.MedComponents {
			medComp := transferMedCompRmToMedComp(&medCompRm)
			// A component the session already has keeps its PCC rule: the update only moves its packet filters to the
			// negotiated ports. Removing and re-creating it made the SMF release the call's QoS flows and set up new
			// ones in the same breath; the phones did not answer that radio reconfiguration and the gNB dropped both
			// (11-11: every video call ended 4 s after it was answered).
			if changed, kept, problem := keepMediaCompRule(appSession, compN, medComp, relatedPccRuleIds); problem != nil {
				return problem, nil
			} else if kept {
				updateSMpolicy = updateSMpolicy || changed
				continue
			}
			removeMediaComp(appSession, compN, deleted)
			if reflect.ValueOf(medComp).IsZero() {
				// remove MediaComp(media Comp is null)
				continue
			}
			// modify MediaComp(remove and reinstall again)
			var pccRule *models.PccRule
			var appID string
			var routeReq *models.AfRoutingRequirement
			var5qi := mediaComponent5qi(appSession.AppSessionContext.AscReqData.Get(), medComp)
			if medComp.MedSubComps != nil {
				var allFlowInfos []models.FlowInformation
				var medSubCompsList []models.MediaSubComponent
				for _, medSubComp := range *medComp.MedSubComps {
					if flowInfos, err := getFlowInfos(&medSubComp); err != nil {
						problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
						return problemDetail, nil
					} else {
						allFlowInfos = append(allFlowInfos, flowInfos...)
						medSubCompsList = append(medSubCompsList, medSubComp)
					}
				}
				if tempPccRule, problemDetail := handleCombinedMediaSubComponents(smPolicy, medComp,
					medSubCompsList, var5qi, allFlowInfos); problemDetail != nil {
					return problemDetail, nil
				} else {
					pccRule = tempPccRule
				}
				for _, medSubComp := range medSubCompsList {
					key := fmt.Sprintf("%d-%d", medComp.MedCompN, medSubComp.FNum)
					relatedPccRuleIds[key] = pccRule.PccRuleId
				}
				updateSMpolicy = true
				maxPrecedence = getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
				continue
			} else if medComp.GetAfAppId() != "" {
				// if medComp.AfAppId has value -> find pccRule by reqData.AfAppId, otherwise create a new pcc rule
				appID = medComp.GetAfAppId()
				routeReq = medComp.AfRoutReq
			} else if ascUpdateData.GetAfAppId() != "" {
				appID = ascUpdateData.GetAfAppId()
				routeReq = medComp.AfRoutReq
			} else {
				problemDetail := util.GetProblemDetail("Media Component needs flows of subComp or afAppId",
					util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				return problemDetail, nil
			}

			_, existingPccRule, found := util.GetPccRuleByAfAppId(smPolicy.PolicyDecision.PccRules, appID)
			if !found { // create new pcc rule
				pccRule = util.CreatePccRule(smPolicy.PccRuleIdGenarator, maxPrecedence+1, nil, appID)
				// Set QoS Data
				// TODO: use real arp
				qosData := util.CreateQosData(smPolicy.PccRuleIdGenarator, var5qi, arpFor(var5qi, util.ArpPriorityAppSession))
				if util.IsGBR5QI(var5qi) {
					// update Qos Data according to request BitRate
					var ul, dl bool
					qosData, ul, dl = updateQosInMedComp(qosData, medComp)
					if problemDetail := modifyRemainBitRate(smPolicy, &qosData, ul, dl); problemDetail != nil {
						return problemDetail, nil
					}
				}
				util.SetPccRuleRelatedData(smPolicy.PolicyDecision, pccRule, nil, &qosData, nil, nil)
				smPolicy.PccRuleIdGenarator++
				maxPrecedence++
			} else {
				pccRule = &existingPccRule
				// update qos
				var qosData models.QosData
				for _, qosID := range pccRule.RefQosData {
					qosData = (*smPolicy.PolicyDecision.QosDecs)[qosID]
					if qosData.GetVar5qi() == var5qi && qosData.GetVar5qi() <= 4 {
						var ul, dl bool
						qosData, ul, dl = updateQosInMedComp((*smPolicy.PolicyDecision.QosDecs)[qosID], medComp)
						if problemDetail := modifyRemainBitRate(smPolicy, &qosData, ul, dl); problemDetail != nil {
							return problemDetail, nil
						}
						(*smPolicy.PolicyDecision.QosDecs)[qosData.QosId] = qosData
					}
				}
			}
			// Modify provisioning of traffic routing information
			if traffRoutSupp {
				pccRule = provisioningOfTrafficRoutingInfo(smPolicy, appID, routeReq, medComp.GetFStatus())
			}
			key := fmt.Sprintf("%d", medComp.MedCompN)
			relatedPccRuleIds[key] = pccRule.PccRuleId
			updateSMpolicy = true
		}
	}

	// Update of traffic routing information
	// TODO: check ascUpdateData.AfAppId with appSessCtx.AscReqData.AfAppId (now ascUpdateData.AfAppId is empty)
	if ascUpdateData.AfRoutReq.Get() != nil && traffRoutSupp {
		logger.PolicyAuthorizationlog.Infow("Traffic routing updated", "routing", ascUpdateData.AfRoutReq)
		appSessCtx.AscReqData.Get().AfRoutReq = transferAfRoutReqRmToAfRoutReq(ascUpdateData.GetAfRoutReq())
		// Update SmPolicyDecision
		pccRule := provisioningOfTrafficRoutingInfo(smPolicy,
			appSessCtx.AscReqData.Get().GetAfAppId(), appSessCtx.AscReqData.Get().AfRoutReq, "")
		key := fmt.Sprintf("appID-%s", *appSessCtx.AscReqData.Get().AfAppId)
		relatedPccRuleIds[key] = pccRule.PccRuleId
		updateSMpolicy = true
	}

	// Merge Original PccRuleId and new
	for key, pccRuleID := range appSession.RelatedPccRuleIds {
		relatedPccRuleIds[key] = pccRuleID
	}

	evSubs := ascUpdateData.EvSubsc.Get()
	if evSubs != nil {
		for _, subs := range evSubs.GetEvents() {
			if subs.GetNotifMethod() == "" {
				// default value "EVENT_DETECTION"
				subs.SetNotifMethod(models.AFNOTIFMETHOD_EVENT_DETECTION)
			}
			eventSubs[subs.Event] = *subs.NotifMethod.Ptr()
			var trig models.PolicyControlRequestTrigger
			switch subs.Event {
			case models.AFEVENTPCF_ACCESS_TYPE_CHANGE:
				trig = models.POLICYCONTROLREQUESTTRIGGER_AC_TY_CH
			// case models.AFEVENTPCF_FAILED_RESOURCES_ALLOCATION:
			// 	// Subscription to Service Data Flow Deactivation
			// 	trig = models.POLICYCONTROLREQUESTTRIGGER_SUCC_RES_ALLO
			case models.AFEVENTPCF_PLMN_CHG:
				trig = models.POLICYCONTROLREQUESTTRIGGER_PLMN_CH
			case models.AFEVENTPCF_QOS_NOTIF:
				// Subscriptions to Service Data Flow QoS notification control
				for _, pccRuleID := range relatedPccRuleIds {
					pccRule := smPolicy.PolicyDecision.PccRules[pccRuleID]
					for _, qosID := range pccRule.RefQosData {
						qosData := (*smPolicy.PolicyDecision.QosDecs)[qosID]
						qosData.Qnc = openapi.PtrBool(true)
						(*smPolicy.PolicyDecision.QosDecs)[qosID] = qosData
					}
				}
				trig = models.POLICYCONTROLREQUESTTRIGGER_QOS_NOTIF
			case models.AFEVENTPCF_SUCCESSFUL_RESOURCES_ALLOCATION:
				// Subscription to resources allocation outcome
				trig = models.POLICYCONTROLREQUESTTRIGGER_SUCC_RES_ALLO
			case models.AFEVENTPCF_USAGE_REPORT:
				trig = models.POLICYCONTROLREQUESTTRIGGER_US_RE
			default:
				logger.PolicyAuthorizationlog.Warnw("Unknown AF event")
				continue
			}
			if !util.CheckPolicyControlReqTrig(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig) {
				smPolicy.PolicyDecision.PolicyCtrlReqTriggers = append(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig)
				updateSMpolicy = true
			}
		}
		// update Context
		if appSessCtx.AscReqData.Get().EvSubsc == nil {
			appSessCtx.AscReqData.Get().EvSubsc = models.NewEventsSubscReqDataWithDefaults()
		}
		appSessCtx.AscReqData.Get().EvSubsc.Events = ascUpdateData.EvSubsc.Get().Events
		if ascUpdateData.EvSubsc.Get().GetNotifUri() != "" {
			appSessCtx.AscReqData.Get().EvSubsc.NotifUri = ascUpdateData.EvSubsc.Get().NotifUri
			appSession.EventUri = ascUpdateData.EvSubsc.Get().GetNotifUri()
		}
		if ascUpdateData.EvSubsc.Get().UsgThres.Get() != nil {
			appSessCtx.AscReqData.Get().EvSubsc.UsgThres = threshRmToThresh(ascUpdateData.EvSubsc.Get().UsgThres.Get())
		}
	} else {
		// remove eventSubs
		appSession.Events = nil
		appSession.EventUri = ""
		appSessCtx.AscReqData.Get().EvSubsc = nil
	}

	// Moification provisioning of sponsored connectivity information
	if ascUpdateData.GetAspId() != "" && ascUpdateData.GetSponId() != "" {
		umID := util.GetUmId(ascUpdateData.GetAspId(), ascUpdateData.GetSponId())
		var umData *models.UsageMonitoringData
		if tempUmData, err := extractUmData(umID, eventSubs,
			threshRmToThresh(ascUpdateData.EvSubsc.Get().UsgThres.Get())); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			return problemDetail, nil
		} else {
			umData = tempUmData
		}
		if err := handleSponsoredConnectivityInformation(smPolicy, relatedPccRuleIds, ascUpdateData.GetAspId(),
			ascUpdateData.GetSponId(), ascUpdateData.GetSponStatus(), umData, &updateSMpolicy); err != nil {
			problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
			return problemDetail, nil
		}
	}

	if len(relatedPccRuleIds) > 0 {
		appSession.RelatedPccRuleIds = relatedPccRuleIds
		appSession.PccRuleIdMapToCompId = reverseStringMap(relatedPccRuleIds)
	}
	appSessCtx.EvsNotif = &models.EventsNotification{}
	// Set Event Subsciption related Data
	if len(eventSubs) > 0 {
		appSession.Events = eventSubs
		if _, exist := eventSubs[models.AFEVENTPCF_PLMN_CHG]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_PLMN_CHG,
			}
			appSessCtx.EvsNotif.EvNotifs = append(appSessCtx.EvsNotif.EvNotifs, afNotif)
			plmnID := smPolicy.PolicyContext.ServingNetwork
			if plmnID != nil {
				appSessCtx.EvsNotif.PlmnId = models.NewPlmnIdNid(plmnID.Mcc, plmnID.Mnc)
			}
		}
		if _, exist := eventSubs[models.AFEVENTPCF_ACCESS_TYPE_CHANGE]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_ACCESS_TYPE_CHANGE,
			}
			appSessCtx.EvsNotif.EvNotifs = append(appSessCtx.EvsNotif.EvNotifs, afNotif)
			appSessCtx.EvsNotif.AccessType = smPolicy.PolicyContext.AccessType
			appSessCtx.EvsNotif.RatType = smPolicy.PolicyContext.RatType
		}
	}
	if appSessCtx.EvsNotif.EvNotifs == nil {
		appSessCtx.EvsNotif = nil
	}

	// TODO: MPS Service
	logger.PolicyAuthorizationlog.Debugw("App session Id Updated", "app_sess_id", appSessID)

	smPolicy.ArrangeExistEventSubscription()

	// Send Notification to SMF, also when a media component was only removed
	if updateSMpolicy || len(deleted.PccRules) > 0 {
		smPolicyID := fmt.Sprintf("%s-%d", smPolicy.PcfUe.Supi, smPolicy.PolicyContext.PduSessionId)
		notification := models.SmPolicyNotification{
			ResourceUri:      openapi.PtrString(util.GetResourceUri(models.SERVICENAME_NPCF_SMPOLICYCONTROL, smPolicyID)),
			SmPolicyDecision: withDeletions(smPolicy.PolicyDecision, deleted),
		}
		notifyevent.DispatchSendSMPolicyUpdateNotifyEvent(smPolicy.PolicyContext.NotificationUri, &notification)
		logger.PolicyAuthorizationlog.Debugw("Send SM Policy Update Notification", "sm_policy_id", smPolicyID)
	}
	return nil, appSessCtx
}

// HandleDeleteEventsSubsc - deletes the Events Subscription subresource
func HandleDeleteEventsSubscContext(request *httpwrapper.Request) *httpwrapper.Response {
	appSessID := request.Params["appSessID"]
	logger.PolicyAuthorizationlog.Debugw("Handle Del AppSessions Events Subsc", "app_session_id", appSessID)

	problemDetails := DeleteEventsSubscContextProcedure(appSessID)
	if problemDetails == nil {
		stats.IncrementPcfPolicyAuthorizationStats("delete", "events_subscriptions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusNoContent, nil, nil)
	} else {
		stats.IncrementPcfPolicyAuthorizationStats("delete", "events_subscriptions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	}
}

func DeleteEventsSubscContextProcedure(appSessID string) *models.ProblemDetails {
	pcfSelf := pcfContext.PCF_Self()
	var appSession *pcfContext.AppSessionData
	if val, ok := pcfSelf.AppSessionPool.Load(appSessID); ok {
		appSession = val.(*pcfContext.AppSessionData)
	}
	if appSession == nil {
		problemDetail := util.GetProblemDetail("can't find app session", util.APPLICATION_SESSION_CONTEXT_NOT_FOUND)
		return problemDetail
	}
	appSession.Events = nil
	appSession.EventUri = ""
	appSession.AppSessionContext.EvsNotif = nil
	appSession.AppSessionContext.AscReqData.Get().EvSubsc = nil

	// changed := appSession.SmPolicyData.ArrangeExistEventSubscription()

	logger.PolicyAuthorizationlog.Debugw("App session Id Del Events Subsc success", "app_sess_id", appSessID)

	smPolicy := appSession.SmPolicyData
	// Send Notification to SMF
	if changed := appSession.SmPolicyData.ArrangeExistEventSubscription(); changed {
		smPolicyID := fmt.Sprintf("%s-%d", smPolicy.PcfUe.Supi, smPolicy.PolicyContext.PduSessionId)
		notification := models.SmPolicyNotification{
			ResourceUri:      openapi.PtrString(util.GetResourceUri(models.SERVICENAME_NPCF_SMPOLICYCONTROL, smPolicyID)),
			SmPolicyDecision: smPolicy.PolicyDecision,
		}
		notifyevent.DispatchSendSMPolicyUpdateNotifyEvent(smPolicy.PolicyContext.NotificationUri, &notification)
		logger.PolicyAuthorizationlog.Debugw("Send SM Policy Update Notification", "sm_policy_id", smPolicyID)
	}
	return nil
}

// HandleUpdateEventsSubsc - creates or modifies an Events Subscription subresource
func HandleUpdateEventsSubscContext(request *httpwrapper.Request) *httpwrapper.Response {
	EventsSubscReqData := request.Body.(models.EventsSubscReqData)
	appSessID := request.Params["appSessID"]
	logger.PolicyAuthorizationlog.Debugw("Handle Put AppSessions Events Subsc", "app_session_id", appSessID)

	response, locationHeader, status, problemDetails := UpdateEventsSubscContextProcedure(appSessID, EventsSubscReqData)
	if problemDetails != nil {
		stats.IncrementPcfPolicyAuthorizationStats("update", "events_subscriptions", "FAILURE")
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	} else if status == http.StatusCreated {
		stats.IncrementPcfPolicyAuthorizationStats("update", "events_subscriptions", "SUCCESS")
		headers := http.Header{
			locationHeaderKey: {locationHeader},
		}
		return httpwrapper.NewResponse(http.StatusCreated, headers, response)
	} else if status == http.StatusOK {
		stats.IncrementPcfPolicyAuthorizationStats("update", "events_subscriptions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusOK, nil, response)
	} else if status == http.StatusNoContent {
		stats.IncrementPcfPolicyAuthorizationStats("update", "events_subscriptions", "SUCCESS")
		return httpwrapper.NewResponse(http.StatusNoContent, nil, response)
	}
	problemDetails = utils.ProblemDetailsUnspecified()
	stats.IncrementPcfPolicyAuthorizationStats("update", "events_subscriptions", "FAILURE")
	return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
}

func SendAppSessionEventNotification(appSession *pcfContext.AppSessionData, request models.EventsNotification) {
	logger.PolicyAuthorizationlog.Debugw("Send App Session Event Notification")
	if appSession == nil {
		logger.PolicyAuthorizationlog.Warnw("Cannot send an application session event notification: no session")
		return
	}
	uri := appSession.EventUri
	if uri != "" {
		request.EvSubsUri = fmt.Sprintf("%s/events-subscription",
			util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSession.AppSessionId))
		postAppSessionCallbackJSON(uri, request, "App Session Event Notification")
	}
}

func UpdateEventsSubscContextProcedure(appSessID string, eventsSubscReqData models.EventsSubscReqData) (
	*models.EventsSubscPutData, string, int, *models.ProblemDetails,
) {
	pcfSelf := pcfContext.PCF_Self()

	var appSession *pcfContext.AppSessionData
	if val, ok := pcfSelf.AppSessionPool.Load(appSessID); ok {
		appSession = val.(*pcfContext.AppSessionData)
	}
	if appSession == nil {
		problemDetail := util.GetProblemDetail("can't find app session", util.APPLICATION_SESSION_CONTEXT_NOT_FOUND)
		return nil, "", int(problemDetail.GetStatus()), problemDetail
	}
	smPolicy := appSession.SmPolicyData
	eventSubs := make(map[models.AfEventPcf]models.AfNotifMethod)

	updataSmPolicy := false
	created := appSession.Events == nil

	for _, subs := range eventsSubscReqData.Events {
		if subs.GetNotifMethod() == "" {
			// default value "EVENT_DETECTION"
			notifMethod := models.AFNOTIFMETHOD_EVENT_DETECTION
			subs.NotifMethod = &notifMethod
		}
		eventSubs[subs.Event] = subs.GetNotifMethod()
		var trig models.PolicyControlRequestTrigger
		switch subs.Event {
		case models.AFEVENTPCF_ACCESS_TYPE_CHANGE:
			trig = models.POLICYCONTROLREQUESTTRIGGER_AC_TY_CH
		// case models.AFEVENTPCF_FAILED_RESOURCES_ALLOCATION:
		// 	// Subscription to Service Data Flow Deactivation
		// 	trig = models.POLICYCONTROLREQUESTTRIGGER_SUCC_RES_ALLO
		case models.AFEVENTPCF_PLMN_CHG:
			trig = models.POLICYCONTROLREQUESTTRIGGER_PLMN_CH
		case models.AFEVENTPCF_QOS_NOTIF:
			// Subscriptions to Service Data Flow QoS notification control
			for _, pccRuleID := range appSession.RelatedPccRuleIds {
				pccRule := smPolicy.PolicyDecision.PccRules[pccRuleID]
				for _, qosID := range pccRule.RefQosData {
					qosData := (*smPolicy.PolicyDecision.QosDecs)[qosID]
					qosData.Qnc = openapi.PtrBool(true)
					(*smPolicy.PolicyDecision.QosDecs)[qosID] = qosData
				}
			}
			trig = models.POLICYCONTROLREQUESTTRIGGER_QOS_NOTIF
		case models.AFEVENTPCF_SUCCESSFUL_RESOURCES_ALLOCATION:
			// Subscription to resources allocation outcome
			trig = models.POLICYCONTROLREQUESTTRIGGER_SUCC_RES_ALLO
		case models.AFEVENTPCF_USAGE_REPORT:
			trig = models.POLICYCONTROLREQUESTTRIGGER_US_RE
		default:
			logger.PolicyAuthorizationlog.Warnw("Unknown AF event")
			continue
		}
		if !util.CheckPolicyControlReqTrig(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig) {
			smPolicy.PolicyDecision.PolicyCtrlReqTriggers = append(smPolicy.PolicyDecision.PolicyCtrlReqTriggers, trig)
			updataSmPolicy = true
		}
	}
	appSessCtx := appSession.AppSessionContext
	// update Context
	if appSessCtx.AscReqData.Get().EvSubsc == nil {
		appSessCtx.AscReqData.Get().EvSubsc = new(models.EventsSubscReqData)
	}
	appSessCtx.AscReqData.Get().EvSubsc.Events = eventsSubscReqData.Events
	appSessCtx.AscReqData.Get().EvSubsc.UsgThres = eventsSubscReqData.UsgThres
	appSessCtx.AscReqData.Get().EvSubsc.NotifUri = eventsSubscReqData.NotifUri
	appSessCtx.EvsNotif = nil
	// update app Session
	appSession.EventUri = eventsSubscReqData.GetNotifUri()
	appSession.Events = eventSubs

	resp := models.EventsSubscPutData{
		EventsSubscReqData: &eventsSubscReqData,
	}
	appSessCtx.EvsNotif = &models.EventsNotification{
		EvSubsUri: eventsSubscReqData.GetNotifUri(),
	}
	// Set Event Subsciption related Data
	if len(eventSubs) > 0 {
		if _, exist := eventSubs[models.AFEVENTPCF_PLMN_CHG]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_PLMN_CHG,
			}
			appSessCtx.EvsNotif.EvNotifs = append(appSessCtx.EvsNotif.EvNotifs, afNotif)
			plmnID := smPolicy.PolicyContext.ServingNetwork
			if plmnID != nil {
				appSessCtx.EvsNotif.PlmnId = models.NewPlmnIdNid(plmnID.Mcc, plmnID.Mnc)
			}
		}
		if _, exist := eventSubs[models.AFEVENTPCF_ACCESS_TYPE_CHANGE]; exist {
			afNotif := models.AfEventNotification{
				Event: models.AFEVENTPCF_ACCESS_TYPE_CHANGE,
			}
			appSessCtx.EvsNotif.EvNotifs = append(appSessCtx.EvsNotif.EvNotifs, afNotif)
			appSessCtx.EvsNotif.AccessType = smPolicy.PolicyContext.AccessType
			appSessCtx.EvsNotif.RatType = smPolicy.PolicyContext.RatType
		}
	}
	if appSessCtx.EvsNotif.EvNotifs == nil {
		appSessCtx.EvsNotif = nil
	}

	resp.EventsNotification = appSessCtx.EvsNotif

	changed := appSession.SmPolicyData.ArrangeExistEventSubscription()

	// Send Notification to SMF
	if updataSmPolicy || changed {
		smPolicyID := fmt.Sprintf("%s-%d", smPolicy.PcfUe.Supi, smPolicy.PolicyContext.PduSessionId)
		notification := models.SmPolicyNotification{
			ResourceUri:      openapi.PtrString(util.GetResourceUri(models.SERVICENAME_NPCF_SMPOLICYCONTROL, smPolicyID)),
			SmPolicyDecision: smPolicy.PolicyDecision,
		}
		notifyevent.DispatchSendSMPolicyUpdateNotifyEvent(smPolicy.PolicyContext.NotificationUri, &notification)
		logger.PolicyAuthorizationlog.Debugw("Send SM Policy Update Notification", "sm_policy_id", smPolicyID)
	}
	if created {
		locationHeader := fmt.Sprintf("%s/events-subscription",
			util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSessID))
		logger.PolicyAuthorizationlog.Debugw("App session Id Create Subscription", "app_sess_id", appSessID)
		return &resp, locationHeader, http.StatusCreated, nil
	} else if resp.EventsNotification != nil {
		logger.PolicyAuthorizationlog.Debugw("App session Id Modify Subscription", "app_sess_id", appSessID)
		return &resp, "", http.StatusOK, nil
	} else {
		logger.PolicyAuthorizationlog.Debugw("App session Id Modify Subscription", "app_sess_id", appSessID)
		return &resp, "", http.StatusNoContent, nil
	}
}

func SendAppSessionTermination(appSession *pcfContext.AppSessionData, request models.TerminationInfo) {
	logger.PolicyAuthorizationlog.Debugw("Send App Session Termination")
	if appSession == nil {
		logger.PolicyAuthorizationlog.Warnw("Cannot send an application session termination: no session")
		return
	}
	uri := appSession.AppSessionContext.AscReqData.Get().GetNotifUri()
	if uri != "" {
		request.ResUri = util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSession.AppSessionId)
		postAppSessionCallbackJSON(uri, request, "App Session Termination")
	}
}

// Handle Create/ Modify Background Data Transfer Policy Indication
func handleBDTPolicyInd(pcfSelf *pcfContext.PCFContext, appSessCtx *models.AppSessionContext) error {
	req := appSessCtx.AscReqData

	var requestSuppFeat pcfContext.SupportedFeature
	if tempRequestSuppFeat, err := pcfContext.NewSupportedFeature(req.Get().SuppFeat); err != nil {
		logger.PolicyAuthorizationlog.Errorw("Sponsored connectivity is disabled by AF")
	} else {
		requestSuppFeat = *tempRequestSuppFeat
	}
	pcfSuppFeat := pcfSelf.PcfSuppFeats[models.SERVICENAME_NPCF_POLICYAUTHORIZATION]
	suppFeat, err := (&pcfSuppFeat).NegotiateWith(&requestSuppFeat)
	if err != nil {
		return fmt.Errorf("failed to negotiate supported features: %w", err)
	}

	respData := models.AppSessionContextRespData{
		ServAuthInfo: models.SERVAUTHINFO_TP_NOT_KNOWN.Ptr(),
		SuppFeat:     openapi.PtrString(suppFeat.String()),
	}
	client := util.GetNudrClient(getDefaultUdrUri(pcfSelf))
	apiReadIndividualBdtDataRequest := client.IndividualBdtDataDocumentAPI.ReadIndividualBdtData(context.Background(), req.Get().GetBdtRefId())
	bdtData, resp, err1 := client.IndividualBdtDataDocumentAPI.ReadIndividualBdtDataExecute(apiReadIndividualBdtDataRequest)
	if err1 != nil {
		return fmt.Errorf("UDR Get BdtData error[%s]", err1.Error())
	} else if resp == nil || resp.StatusCode != http.StatusOK {
		return fmt.Errorf("UDR Get BdtData error")
	} else {
		defer func() {
			if rspCloseErr := resp.Body.Close(); rspCloseErr != nil {
				logger.PolicyAuthorizationlog.Errorw("ReadIndividualBdtDataExecute response body cannot close", "error", rspCloseErr)
			}
		}()
		if bdtData.TransPolicy.RecTimeInt.GetStartTime().After(time.Now()) {
			respData.ServAuthInfo = models.SERVAUTHINFO_TP_NOT_YET_OCURRED.Ptr()
		} else if bdtData.TransPolicy.RecTimeInt.GetStopTime().Before(time.Now()) {
			respData.ServAuthInfo = models.SERVAUTHINFO_TP_EXPIRED.Ptr()
		}
	}
	appSessCtx.AscRespData = &respData
	return nil
}

// provisioning of sponsored connectivity information
func handleSponsoredConnectivityInformation(smPolicy *pcfContext.UeSmPolicyData, relatedPccRuleIds map[string]string,
	aspID, sponID string, sponStatus models.SponsoringStatus, umData *models.UsageMonitoringData,
	updateSMpolicy *bool,
) error {
	if sponStatus == models.SPONSORINGSTATUS_SPONSOR_DISABLED {
		logger.PolicyAuthorizationlog.Debugw("Sponsored connectivity is disabled by AF")
		umID := util.GetUmId(aspID, sponID)
		for _, pccRuleID := range relatedPccRuleIds {
			pccRule := smPolicy.PolicyDecision.PccRules[pccRuleID]
			for _, chgID := range pccRule.RefChgData {
				// disables sponsoring a service
				chgData := smPolicy.PolicyDecision.ChgDecs[chgID]
				if chgData.GetAppSvcProvId() == aspID && chgData.GetSponsorId() == sponID {
					chgData.SetSponsorId("")
					chgData.SetAppSvcProvId("")
					chgData.SetReportingLevel(models.REPORTINGLEVEL_SER_ID_LEVEL)
					smPolicy.PolicyDecision.ChgDecs[chgID] = chgData
					*updateSMpolicy = true
				}
			}
			if pccRule.RefUmData != nil {
				pccRule.RefUmData = nil
				smPolicy.PolicyDecision.PccRules[pccRuleID] = pccRule
			}
			// disable the usage monitoring
			// TODO: As a result, PCF gets the accumulated usage of the sponsored data connectivity
			delete(smPolicy.PolicyDecision.UmDecs, umID)
		}
	} else {
		if umData != nil {
			supp := util.CheckSuppFeat(smPolicy.PolicyDecision.GetSuppFeat(), 5) // UMC support = 5 in 29512
			if !supp {
				err := fmt.Errorf("usage monitor control is not supported in SMF")
				return err
			}
		}
		chgIDUsed := false
		chgID := util.GetChgId(smPolicy.ChargingIdGenarator)
		for _, pccRuleID := range relatedPccRuleIds {
			pccRule := smPolicy.PolicyDecision.PccRules[pccRuleID]
			chgData := models.ChargingData{
				ChgId: chgID,
			}
			if pccRule.RefChgData != nil {
				chgID := pccRule.RefChgData[0]
				chgData = smPolicy.PolicyDecision.ChgDecs[chgID]
			} else {
				chgIDUsed = true
			}
			// TODO: PCF, based on operator policies, shall check whether it is required to
			// validate the sponsored connectivity data.
			// If it is required, it shall perform the authorizations based on sponsored data connectivity profiles.
			// If the authorization fails, the PCF shall send HTTP "403 Forbidden" with the "cause" attribute set to
			// "UNAUTHORIZED_SPONSORED_DATA_CONNECTIVITY"
			pccRule.RefChgData = []string{chgData.ChgId}
			chgData.ReportingLevel = *models.NewNullableReportingLevel(models.REPORTINGLEVEL_SPON_CON_LEVEL.Ptr())
			chgData.SetSponsorId(sponID)
			chgData.SetAppSvcProvId(aspID)
			if umData != nil {
				pccRule.RefUmData = []string{umData.UmId}
			}
			util.SetPccRuleRelatedData(smPolicy.PolicyDecision, &pccRule, nil, nil, &chgData, umData)
			*updateSMpolicy = true
		}
		if chgIDUsed {
			smPolicy.ChargingIdGenarator++
		}
		// TODO: handling UE is roaming in VPLMN case
	}
	return nil
}

func getMaxPrecedence(pccRules map[string]models.PccRule) (maxVaule int32) {
	maxVaule = 0
	for _, rule := range pccRules {
		if rule.GetPrecedence() > maxVaule {
			maxVaule = rule.GetPrecedence()
		}
	}
	return
}

func getMaxPccRuleIdNum(pccRules map[string]models.PccRule) int32 {
	var maxVal int32
	foundNumericID := false
	for id := range pccRules {
		n, ok := parsePccRuleID(id)
		if !ok {
			continue
		}
		foundNumericID = true
		if n > maxVal {
			maxVal = n
		}
	}
	if !foundNumericID {
		return int32(len(pccRules))
	}
	return maxVal
}

func parsePccRuleID(id string) (int32, bool) {
	if n, err := strconv.ParseInt(id, 10, 32); err == nil {
		return int32(n), true
	}

	const legacyPrefix = "PccRuleId-"
	if trimmedID, found := strings.CutPrefix(id, legacyPrefix); found {
		if n, err := strconv.ParseInt(trimmedID, 10, 32); err == nil {
			return int32(n), true
		}
	}

	return 0, false
}

/*
func getFlowInfos(comp models.MediaComponent) (flows []models.FlowInformation, err error) {
	for _, subComp := range comp.MedSubComps {
		if subComp.EthfDescs != nil {
			return nil, fmt.Errorf("Flow Description with Mac Address does not support")
		}
		fStatus := subComp.FStatus
		if subComp.FlowUsage == models.FLOWUSAGE_RTCP {
			fStatus = models.FLOWSTATUS_ENABLED
		} else if fStatus == "" {
			fStatus = comp.FStatus
		}
		if fStatus == models.FLOWSTATUS_REMOVED {
			continue
		}
		// gate control
		statusUsage := map[models.FlowDirection]bool{
			models.FLOWDIRECTION_UPLINK:   true,
			models.FLOWDIRECTION_DOWNLINK: true,
		}
		switch fStatus {
		case models.FLOWSTATUS_ENABLED_UPLINK:
			statusUsage[models.FLOWDIRECTION_DOWNLINK] = false
		case models.FLOWSTATUS_ENABLED_DOWNLINK:
			statusUsage[models.FLOWDIRECTION_UPLINK] = false
		case models.FLOWSTATUS_DISABLED:
			statusUsage[models.FLOWDIRECTION_DOWNLINK] = false
			statusUsage[models.FLOWDIRECTION_UPLINK] = false
		}
		for _, desc := range subComp.FDescs {
			flowDesc, flowDir, err := flowDescFromN5toN7(desc)
			if err != nil {
				return nil, err
			}
			flowInfo := models.FlowInformation{
				FlowDescription:   flowDesc,
				FlowDirection:     models.FlowDirectionRm(flowDir),
				PacketFilterUsage: statusUsage[flowDir],
				TosTrafficClass:   subComp.TosTrCl,
			}
			flows = append(flows, flowInfo)
		}
	}
	return
}
*/

func getFlowInfos(subComp *models.MediaSubComponent) ([]models.FlowInformation, error) {
	var flows []models.FlowInformation
	if subComp.EthfDescs != nil {
		return nil, fmt.Errorf("flow description with mac address not supported")
	}
	if subComp.GetFlowUsage() == models.FLOWUSAGE_RTCP {
		subComp.SetFStatus(models.FLOWSTATUS_ENABLED)
	}
	if subComp.GetFStatus() == models.FLOWSTATUS_REMOVED {
		return nil, nil
	}
	// gate control
	statusUsage := map[models.FlowDirectionRm]bool{
		models.FLOWDIRECTIONRM_UPLINK:   true,
		models.FLOWDIRECTIONRM_DOWNLINK: true,
	}
	switch subComp.GetFStatus() {
	case models.FLOWSTATUS_ENABLED_UPLINK:
		statusUsage[models.FLOWDIRECTIONRM_DOWNLINK] = false
	case models.FLOWSTATUS_ENABLED_DOWNLINK:
		statusUsage[models.FLOWDIRECTIONRM_UPLINK] = false
	case models.FLOWSTATUS_DISABLED:
		statusUsage[models.FLOWDIRECTIONRM_DOWNLINK] = false
		statusUsage[models.FLOWDIRECTIONRM_UPLINK] = false
	}
	for _, desc := range subComp.FDescs {
		flowDesc, flowDir, err := flowDescFromN5toN7(desc)
		if err != nil {
			return nil, err
		}
		flowInfo := models.NewFlowInformation()
		flowInfo.SetFlowDescription(flowDesc)
		flowInfo.SetFlowDirection(flowDir)
		flowInfo.SetPacketFilterUsage(statusUsage[flowDir])
		flowInfo.SetTosTrafficClass(subComp.GetTosTrCl())
		flows = append(flows, *flowInfo)
	}
	return flows, nil
}

func flowDescFromN5toN7(n5Flow string) (n7Flow string, direction models.FlowDirectionRm, err error) {
	if strings.HasPrefix(n5Flow, "permit out") {
		n7Flow = n5Flow
		direction = models.FLOWDIRECTIONRM_DOWNLINK
	} else if strings.HasPrefix(n5Flow, "permit in") {
		n7Flow = strings.ReplaceAll(n5Flow, "permit in", "permit out")
		direction = models.FLOWDIRECTIONRM_UPLINK
	} else if strings.HasPrefix(n5Flow, "permit inout") {
		n7Flow = strings.ReplaceAll(n5Flow, "permit inout", "permit out")
		direction = models.FLOWDIRECTIONRM_BIDIRECTIONAL
	} else {
		err = fmt.Errorf("invaild flow description[%s]", n5Flow)
	}
	return
}

func updateQosInMedComp(qosData models.QosData, comp *models.MediaComponent) (models.QosData,
	bool, bool,
) {
	var dlExist bool
	var ulExist bool
	updatedQosData := qosData
	if comp.GetFStatus() == models.FLOWSTATUS_REMOVED {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(""))
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(""))
		return updatedQosData, ulExist, dlExist
	}
	maxBwUl := 0.0
	maxBwDl := 0.0
	minBwUl := 0.0
	minBwDl := 0.0
	for _, subsComp := range comp.GetMedSubComps() {
		for _, flow := range subsComp.FDescs {
			_, dir, err := flowDescFromN5toN7(flow)
			if err != nil {
				logger.PolicyAuthorizationlog.Errorw("FlowDescFromN5toN7 error", "update_qos_in_med_comp", err)
			}
			both := false
			if dir == models.FLOWDIRECTIONRM_BIDIRECTIONAL {
				both = true
			}
			if subsComp.GetFlowUsage() != models.FLOWUSAGE_RTCP {
				// not RTCP
				if both || dir == models.FLOWDIRECTIONRM_UPLINK {
					ulExist = true
					if comp.GetMarBwUl() != "" {
						bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwUl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwUl += bwUl
					}
					if comp.GetMirBwUl() != "" {
						bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMirBwUl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						minBwUl += bwUl
					}
				}
				if both || dir == models.FLOWDIRECTIONRM_DOWNLINK {
					dlExist = true
					if comp.GetMarBwDl() != "" {
						bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwDl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwDl += bwDl
					}
					if comp.GetMirBwDl() != "" {
						bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMirBwDl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						minBwDl += bwDl
					}
				}
			} else {
				if both || dir == models.FLOWDIRECTIONRM_UPLINK {
					ulExist = true
					if subsComp.GetMarBwUl() != "" {
						bwUl, err := pcfContext.ConvertBitRateToKbps(subsComp.GetMarBwUl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwUl += bwUl
					} else if comp.GetMarBwUl() != "" {
						bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwUl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwUl += (0.05 * bwUl)
					}
				}
				if both || dir == models.FLOWDIRECTIONRM_DOWNLINK {
					dlExist = true
					if subsComp.GetMarBwDl() != "" {
						bwDl, err := pcfContext.ConvertBitRateToKbps(subsComp.GetMarBwDl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwDl += bwDl
					} else if comp.GetMarBwDl() != "" {
						bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwDl())
						if err != nil {
							logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_comp", err)
						}
						maxBwDl += (0.05 * bwDl)
					}
				}
			}
		}
	}
	// update Downlink MBR
	if maxBwDl == 0.0 {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(comp.GetMarBwDl()))
	} else {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(maxBwDl)))
	}
	// update Uplink MBR
	if maxBwUl == 0.0 {
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(comp.GetMarBwUl()))
	} else {
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(maxBwUl)))
	}
	// if gbr == 0 then assign gbr = mbr

	// update Downlink GBR
	if minBwDl != 0.0 {
		updatedQosData.GbrDl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(minBwDl)))
	}
	// update Uplink GBR
	if minBwUl != 0.0 {
		updatedQosData.GbrUl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(minBwUl)))
	}
	return updatedQosData, ulExist, dlExist
}

func updateQosInMedSubComp(qosData *models.QosData, comp *models.MediaComponent,
	subsComp *models.MediaSubComponent,
) (updatedQosData models.QosData, ulExist, dlExist bool) {
	updatedQosData = *qosData
	if comp.GetFStatus() == models.FLOWSTATUS_REMOVED {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(""))
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(""))
		return updatedQosData, false, false
	}
	maxBwUl := 0.0
	maxBwDl := 0.0
	minBwUl := 0.0
	minBwDl := 0.0
	for _, flow := range subsComp.FDescs {
		_, dir, err := flowDescFromN5toN7(flow)
		if err != nil {
			logger.PolicyAuthorizationlog.Errorw("FlowDescFromN5toN7 error", "update_qos_in_med_sub_comp", err)
		}
		both := false
		if dir == models.FLOWDIRECTIONRM_BIDIRECTIONAL {
			both = true
		}
		if subsComp.GetFlowUsage() != models.FLOWUSAGE_RTCP {
			// not RTCP
			if both || dir == models.FLOWDIRECTIONRM_UPLINK {
				ulExist = true
				if comp.GetMarBwUl() != "" {
					bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwUl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwUl += bwUl
				}
				if comp.GetMirBwUl() != "" {
					bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMirBwUl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					minBwUl += bwUl
				}
			}
			if both || dir == models.FLOWDIRECTIONRM_DOWNLINK {
				dlExist = true
				if comp.GetMarBwDl() != "" {
					bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwDl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwDl += bwDl
				}
				if comp.GetMirBwDl() != "" {
					bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMirBwDl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					minBwDl += bwDl
				}
			}
		} else {
			if both || dir == models.FLOWDIRECTIONRM_UPLINK {
				ulExist = true
				if subsComp.GetMarBwUl() != "" {
					bwUl, err := pcfContext.ConvertBitRateToKbps(subsComp.GetMarBwUl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwUl += bwUl
				} else if comp.GetMarBwUl() != "" {
					bwUl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwUl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwUl += (0.05 * bwUl)
				}
			}
			if both || dir == models.FLOWDIRECTIONRM_DOWNLINK {
				dlExist = true
				if subsComp.GetMarBwDl() != "" {
					bwDl, err := pcfContext.ConvertBitRateToKbps(subsComp.GetMarBwDl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwDl += bwDl
				} else if comp.GetMarBwDl() != "" {
					bwDl, err := pcfContext.ConvertBitRateToKbps(comp.GetMarBwDl())
					if err != nil {
						logger.PolicyAuthorizationlog.Errorw("PcfContext ConvertBitRateToKbps error", "update_qos_in_med_sub_comp", err)
					}
					maxBwDl += (0.05 * bwDl)
				}
			}
		}
	}

	// update Downlink MBR
	if maxBwDl == 0.0 {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(comp.GetMarBwDl()))
	} else {
		updatedQosData.MaxbrDl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(maxBwDl)))
	}
	// update Uplink MBR
	if maxBwUl == 0.0 {
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(comp.GetMarBwUl()))
	} else {
		updatedQosData.MaxbrUl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(maxBwUl)))
	}
	// if gbr == 0 then assign gbr = mbr
	// update Downlink GBR
	if minBwDl != 0.0 {
		updatedQosData.GbrDl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(minBwDl)))
	}
	// update Uplink GBR
	if minBwUl != 0.0 {
		updatedQosData.GbrUl = *openapi.NewNullableString(openapi.PtrString(pcfContext.ConvertBitRateToString(minBwUl)))
	}
	return updatedQosData, ulExist, dlExist
}

// withDeletions returns a copy of decision in which the PCC rules and QoS data recorded in
// deleted appear as empty entries. TS 29.512 removes them at the SMF with such an entry; a rule
// that is only left out of the notification stays installed there, with its QoS flow. An entry
// the decision still holds, because a new rule reused the identifier, is kept.
func withDeletions(decision, deleted *models.SmPolicyDecision) *models.SmPolicyDecision {
	if decision == nil || deleted == nil || (len(deleted.PccRules) == 0 && deleted.QosDecs == nil) {
		return decision
	}
	out := *decision
	out.PccRules = make(map[string]models.PccRule, len(decision.PccRules)+len(deleted.PccRules))
	for id, rule := range decision.PccRules {
		out.PccRules[id] = rule
	}
	for id := range deleted.PccRules {
		if _, kept := out.PccRules[id]; !kept {
			out.PccRules[id] = models.PccRule{}
		}
	}
	if deleted.QosDecs != nil {
		qosDecs := make(map[string]models.QosData)
		for id, qos := range decision.GetQosDecs() {
			qosDecs[id] = qos
		}
		for id := range *deleted.QosDecs {
			if _, kept := qosDecs[id]; !kept {
				qosDecs[id] = models.QosData{}
			}
		}
		out.QosDecs = &qosDecs
	}
	return &out
}

// carriesVoiceOrVideo reports whether any media component is audio or video.
func carriesVoiceOrVideo(medComps map[string]models.MediaComponent) bool {
	for _, medComp := range medComps {
		switch medComp.GetMedType() {
		case models.MEDIATYPE_AUDIO, models.MEDIATYPE_VIDEO:
			return true
		}
	}
	return false
}

// purgeVoiceAppSessions deletes the earlier application sessions of this PDU session that carry
// voice or video. Sessions without such media, for example ones created through the NEF, stay.
func purgeVoiceAppSessions(smPolicy *pcfContext.UeSmPolicyData) {
	for _, appSessID := range smPolicy.AppSessionIds() {
		val, ok := pcfContext.PCF_Self().AppSessionPool.Load(appSessID)
		if !ok {
			continue
		}
		appSession := val.(*pcfContext.AppSessionData)
		if appSession.AppSessionContext == nil ||
			!carriesVoiceOrVideo(appSession.AppSessionContext.AscReqData.Get().GetMedComponents()) {
			continue
		}
		logger.PolicyAuthorizationlog.Infow("Application session replaced by a new voice or video session", "app_session_id", appSessID)
		if problem := DeleteAppSessionContextProcedure(appSessID, nil); problem != nil {
			logger.PolicyAuthorizationlog.Warnw("Application session not deleted", "app_session_id", appSessID, "error", problem.GetDetail())
		}
	}
}

// mediaType5qi is the 5QI of a media component's type (TS 29.513 7.3.3 default mapping); a type missing from the map
// keeps 9 instead of becoming 5QI 0, which is not a valid 5QI.
// TODO: use specific algorithm instead of default, details in subsclause 7.3.3 of TS 29513
// mediaComponent5qi is the 5QI of a media component (TS 29.513 §7.3.3): an MCPTT session (the AF names the user's
// MCPTT ID, TS 29.514) gets the mission critical push to talk voice 5QI for its media and floor control, and the
// mission critical signalling 5QI for a CONTROL component (its SIP); any other session goes by the media type.
func mediaComponent5qi(asc *models.AppSessionContextReqData, medComp *models.MediaComponent) int32 {
	if asc != nil && asc.GetMcpttId() != "" {
		switch medComp.GetMedType() {
		case models.MEDIATYPE_CONTROL:
			return util.FiveQIMcSignalling
		case models.MEDIATYPE_VIDEO:
			return util.FiveQIMcVideo // MCVideo (TS 23.289 §4.3: 5QI 67)
		}
		return util.FiveQIMcpttVoice
	}
	return mediaType5qi(medComp)
}

// arpFor is a flow's ARP priority level: mission critical flows get the highest (they pre-empt others when the cell
// is full), every other flow the level given.
func arpFor(var5qi, other int32) int32 {
	if util.IsMissionCritical5QI(var5qi) {
		return util.ArpPriorityMission
	}
	return other
}

func mediaType5qi(medComp *models.MediaComponent) int32 {
	if q, ok := util.MediaTypeTo5qiMap[medComp.GetMedType()]; ok {
		return q
	}
	return 9
}

// keepMediaCompRule updates in place the PCC rule a media component already has: same rule, same QoS data (5QI and
// bit rates as granted), its packet filters replaced by the update's flows — a filter whose flow is unchanged keeps
// its id. It reports kept=false when the component has no rule yet, or its media type now needs another 5QI: then
// the caller removes and re-creates it. changed says whether the filters moved (the SMF need not be told otherwise).
func keepMediaCompRule(appSession *pcfContext.AppSessionData, compN string, medComp *models.MediaComponent,
	related map[string]string,
) (changed, kept bool, problem *models.ProblemDetails) {
	smPolicy := appSession.SmPolicyData
	asc := appSession.AppSessionContext.AscReqData.Get()
	if medComp.MedSubComps == nil || len(*medComp.MedSubComps) == 0 || asc == nil || asc.MedComponents == nil ||
		smPolicy == nil || smPolicy.PolicyDecision == nil {
		return false, false, nil
	}
	old, exist := (*asc.MedComponents)[compN]
	if !exist || old.MedSubComps == nil {
		return false, false, nil
	}
	ruleID := ""
	for _, sub := range *old.MedSubComps {
		if id := appSession.RelatedPccRuleIds[fmt.Sprintf("%d-%d", old.MedCompN, sub.FNum)]; id != "" {
			ruleID = id
			break
		}
	}
	rule, exist := smPolicy.PolicyDecision.PccRules[ruleID]
	if ruleID == "" || !exist {
		return false, false, nil
	}
	want := mediaComponent5qi(asc, medComp)
	for _, qosID := range rule.RefQosData {
		if smPolicy.PolicyDecision.QosDecs == nil {
			return false, false, nil
		}
		if q, ok := (*smPolicy.PolicyDecision.QosDecs)[qosID]; !ok || q.GetVar5qi() != want {
			return false, false, nil
		}
	}

	var flows []models.FlowInformation
	for _, sub := range *medComp.MedSubComps {
		infos, err := getFlowInfos(&sub)
		if err != nil {
			return false, false, util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
		}
		flows = append(flows, infos...)
	}
	if len(flows) == 0 { // every flow removed: that is a removal, not a move
		return false, false, nil
	}
	had := make(map[string]models.FlowInformation, len(rule.FlowInfos))
	for _, f := range rule.FlowInfos {
		had[f.GetFlowDescription()] = f
	}
	now := make(map[string]bool, len(flows))
	for i := range flows {
		desc := flows[i].GetFlowDescription()
		if prev, ok := had[desc]; ok {
			flows[i].SetPackFiltId(prev.GetPackFiltId())
		} else {
			flows[i].SetPackFiltId(util.GetPackFiltId(smPolicy.PackFiltIdGenarator))
			smPolicy.PackFiltMapToPccRuleId[flows[i].GetPackFiltId()] = ruleID
			smPolicy.PackFiltIdGenarator++
			changed = true
		}
		now[desc] = true
	}
	for desc, f := range had {
		if !now[desc] {
			delete(smPolicy.PackFiltMapToPccRuleId, f.GetPackFiltId())
			changed = true
		}
	}
	if changed {
		rule.FlowInfos = flows
		smPolicy.PolicyDecision.PccRules[ruleID] = rule
	}

	// the component as updated, under the same rule: a later update or the session's end finds it by these keys
	for _, sub := range *old.MedSubComps {
		delete(appSession.RelatedPccRuleIds, fmt.Sprintf("%d-%d", old.MedCompN, sub.FNum))
	}
	for _, sub := range *medComp.MedSubComps {
		key := fmt.Sprintf("%d-%d", medComp.MedCompN, sub.FNum)
		related[key] = ruleID
		appSession.RelatedPccRuleIds[key] = ruleID
	}
	(*asc.MedComponents)[compN] = *medComp
	return changed, true, nil
}

func removeMediaComp(appSession *pcfContext.AppSessionData, compN string, deleted *models.SmPolicyDecision) {
	idMaps := appSession.RelatedPccRuleIds
	smPolicy := appSession.SmPolicyData
	if idMaps != nil {
		if appSession.AppSessionContext.AscReqData.Get().MedComponents == nil {
			return
		}
		medComponents := *appSession.AppSessionContext.AscReqData.Get().MedComponents
		comp, exist := medComponents[compN]
		if !exist {
			return
		}
		// The keys are built from the component and sub-component numbers, as on
		// creation. The JSON map keys need not match those numbers, and a key that
		// misses leaves the PCC rule installed after the call has ended.
		if comp.MedSubComps != nil {
			medSubComps := *comp.MedSubComps
			removed := map[string]bool{}
			for _, medSubComp := range medSubComps {
				key := fmt.Sprintf("%d-%d", comp.MedCompN, medSubComp.FNum)
				pccRuleID := idMaps[key]
				// Sub-components of one media component share a PCC rule.
				if !removed[pccRuleID] {
					removed[pccRuleID] = true
					if err := smPolicy.RemovePccRule(pccRuleID, deleted); err != nil {
						logger.PolicyAuthorizationlog.Warnw("Remove media comp failed", "error", err)
					}
				}
				delete(appSession.RelatedPccRuleIds, key)
				delete(appSession.PccRuleIdMapToCompId, pccRuleID)
			}
		} else {
			key := fmt.Sprintf("%d", comp.MedCompN)
			pccRuleID := idMaps[key]
			err := smPolicy.RemovePccRule(pccRuleID, deleted)
			if err != nil {
				logger.PolicyAuthorizationlog.Warnw("Remove media comp failed", "error", err)
			}
			delete(appSession.RelatedPccRuleIds, key)
			delete(appSession.PccRuleIdMapToCompId, pccRuleID)
		}
		delMedComponents := *appSession.AppSessionContext.AscReqData.Get().MedComponents
		delete(delMedComponents, compN)
	}
}

// func removeMediaSubComp(appSession *pcfContext.AppSessionData, compN, fNum string) {
// 	key := fmt.Sprintf("%s-%s", compN, fNum)
// 	idMaps := appSession.RelatedPccRuleIds
// 	smPolicy := appSession.SmPolicyData
// 	if idMaps != nil {
// 		if appSession.AppSessionContext.AscReqData.MedComponents == nil {
// 			return
// 		}
// 		if comp, exist := appSession.AppSessionContext.AscReqData.MedComponents[compN]; exist {
// 			pccRuleID := idMaps[key]
// 			smPolicy.RemovePccRule(pccRuleID, nil)
// 			delete(appSession.RelatedPccRuleIds, key)
// 			delete(comp.MedSubComps, fNum)
// 			appSession.AppSessionContext.AscReqData.MedComponents[compN] = comp
// 		}
// 	}
// 	return
// }

func threshRmToThresh(threshrm *models.UsageThresholdRm) *models.UsageThreshold {
	if threshrm == nil {
		return nil
	}
	usageThreshold := models.NewUsageThreshold()
	usageThreshold.SetDuration(*threshrm.Duration.Get())
	usageThreshold.SetTotalVolume(*threshrm.TotalVolume.Get())
	usageThreshold.SetDownlinkVolume(*threshrm.DownlinkVolume.Get())
	usageThreshold.SetUplinkVolume(*threshrm.UplinkVolume.Get())
	return usageThreshold
}

func extractUmData(umID string, eventSubs map[models.AfEventPcf]models.AfNotifMethod,
	threshold *models.UsageThreshold,
) (umData *models.UsageMonitoringData, err error) {
	if _, umExist := eventSubs[models.AFEVENTPCF_USAGE_REPORT]; umExist {
		if threshold == nil {
			return nil, fmt.Errorf("UsageThreshold is nil in USAGE REPORT Subscription")
		} else {
			tmp := util.CreateUmData(umID, *threshold)
			umData = &tmp
		}
	}
	return
}

func modifyRemainBitRate(smPolicy *pcfContext.UeSmPolicyData, qosData *models.QosData,
	ulExist, dlExist bool,
) *models.ProblemDetails {
	// if request GBR == 0, qos GBR = MBR
	// if request GBR > remain GBR, qos GBR = remain GBR
	if ulExist {
		if qosData.GetGbrUl() == "" {
			// err = pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrUL, qosData.MaxbrUl)
			if err := pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrUL, qosData.GetMaxbrUl()); err != nil {
				qosData.GbrUl = *openapi.NewNullableString(openapi.PtrString(pcfContext.DecreaseRamainBitRateToZero(smPolicy.RemainGbrUL)))
			} else {
				qosData.GbrUl = qosData.MaxbrUl
			}
		} else {
			// err = pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrUL, qosData.GbrUl)
			if err := pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrUL, qosData.GetGbrUl()); err != nil {
				problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				// sendProblemDetail(httpChannel, err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				return problemDetail
			}
		}
	}
	if dlExist {
		if qosData.GetGbrDl() == "" {
			// err = pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrDL, qosData.MaxbrDl)
			if err := pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrDL, qosData.GetMaxbrDl()); err != nil {
				qosData.GbrDl = *openapi.NewNullableString(openapi.PtrString(pcfContext.DecreaseRamainBitRateToZero(smPolicy.RemainGbrDL)))
			} else {
				qosData.GbrDl = qosData.MaxbrDl
			}
		} else {
			// err = pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrDL, qosData.GbrDl)
			if err := pcfContext.DecreaseRamainBitRate(smPolicy.RemainGbrDL, qosData.GetGbrDl()); err != nil {
				// if Policy failed, revert remain GBR to original GBR
				pcfContext.IncreaseRamainBitRate(smPolicy.RemainGbrUL, *qosData.GbrUl.Get())
				problemDetail := util.GetProblemDetail(err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				// sendProblemDetail(httpChannel, err.Error(), util.REQUESTED_SERVICE_NOT_AUTHORIZED)
				return problemDetail
			}
		}
	}
	return nil
}

func provisioningOfTrafficRoutingInfo(smPolicy *pcfContext.UeSmPolicyData, appID string,
	routeReq *models.AfRoutingRequirement, fStatus models.FlowStatus,
) *models.PccRule {
	var tcData *models.TrafficControlData
	var pccRule *models.PccRule

	// TODO : handle temporal or spatial validity
	_, existingPccRule, found := util.GetPccRuleByAfAppId(smPolicy.PolicyDecision.PccRules, appID)
	if found {
		pccRule = &existingPccRule
		// Update TcData
		var tcID string
		if len(pccRule.RefTcData) > 0 {
			// 1 PCC rule only supports 1 TrafficControlData
			// TODO: 1 PCC rule supports multiple TrafficControlData
			// Re-use the original tcID
			tcID = pccRule.RefTcData[0]
			if smPolicy.PolicyDecision.TraffContDecs == nil {
				logger.PolicyAuthorizationlog.Errorw("TraffContDecs is nil", "tc_id", tcID)
				tcData = util.CreateTcData(0, tcID, fStatus)
			} else {
				if data, exists := (*smPolicy.PolicyDecision.TraffContDecs)[tcID]; exists {
					tcData = &data
				} else {
					logger.PolicyAuthorizationlog.Errorw("TraffContDecs not found", "traff_cont_decs", tcID)
					tcData = util.CreateTcData(0, tcID, fStatus)
				}
			}
		} else {
			// tcID's number equals to pccRuleID's number
			tcID = strings.ReplaceAll(pccRule.PccRuleId, "PccRule", "Tc")
			tcData = util.CreateTcData(0, tcID, fStatus)
			pccRule.RefTcData = []string{tcID}
		}
		tcData.RouteToLocs = routeReq.RouteToLocs
		tcData.UpPathChgEvent = routeReq.UpPathChgSub
		pccRule.AppReloc = routeReq.AppReloc
		util.SetPccRuleRelatedData(smPolicy.PolicyDecision, pccRule, tcData, nil, nil, nil)
		logger.PolicyAuthorizationlog.Infow("Traffic control data updated in a PCC rule", "traffic_control", tcID, "pcc_rule", pccRule.PccRuleId)
	} else {
		// Create a Pcc Rule if afappID dose not match any pcc rule
		maxPrecedence := getMaxPrecedence(smPolicy.PolicyDecision.PccRules)
		pccRule = util.CreatePccRule(smPolicy.PccRuleIdGenarator, maxPrecedence+1, nil, appID)
		tcData = util.CreateTcData(smPolicy.PccRuleIdGenarator, "", fStatus)
		tcData.RouteToLocs = routeReq.RouteToLocs
		tcData.UpPathChgEvent = routeReq.UpPathChgSub
		pccRule.RefTcData = []string{tcData.TcId}
		util.SetPccRuleRelatedData(smPolicy.PolicyDecision, pccRule, tcData, nil, nil, nil)
		smPolicy.PccRuleIdGenarator++
		logger.PolicyAuthorizationlog.Infow("PCC rule created with new traffic control data", "pcc_rule", pccRule.PccRuleId, "traffic_control", tcData.TcId)
	}
	return pccRule
}

func reverseStringMap(srcMap map[string]string) map[string]string {
	if srcMap == nil {
		return nil
	}
	reverseMap := make(map[string]string)
	for key, value := range srcMap {
		reverseMap[value] = key
	}
	return reverseMap
}
