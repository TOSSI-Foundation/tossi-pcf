<!-- SPDX-FileCopyrightText: 2026 TOSSI Foundation -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

<p align="center">
  <img src="docs/images/tossi_logo.webp" width="96" alt="TOSSI logo">
</p>

<h1 align="center">TOSSI Core PCF</h1>

<p align="center">
  The Policy Control Function of TOSSI Core, the 5G standalone core of the TOSSI Foundation.
</p>

<p align="center">
  <a href="https://tossi.org/docs/"><b>Documentation</b></a>
  &nbsp;·&nbsp;
  <a href="https://github.com/TOSSI-Foundation/TOSSI-CORE">TOSSI Core</a>
  &nbsp;·&nbsp;
  <a href="#build-from-source">Build from source</a>
</p>

## Overview

The PCF decides the policies that the other network functions enforce. It gives access and mobility policies to the
AMF, and session management policies (PCC rules, session rules and QoS) to the SMF. An application function, such as
the IMS or the mission critical server, asks the PCF for QoS for a call through policy authorization, and the PCF
updates the PDU session through the SMF.

TOSSI Core PCF is based on the SD-Core PCF (Open Networking Foundation), which is derived from free5GC. It runs as one
of the network functions of [TOSSI Core](https://github.com/TOSSI-Foundation/TOSSI-CORE). It registers with the NRF,
and takes its policy configuration from TOSSI NMS.

| Item | Value |
|---|---|
| Version | 3.2.2 (see `VERSION`) |
| Go module | `github.com/TOSSI-Foundation/tossi-pcf` |
| Container image | `tossi/pcf:<version>` |
| Configuration | a YAML file (`pcf -cfg <file>`) and policies polled from TOSSI NMS |
| Licence | Apache-2.0 |

## Features

| Feature | Description |
|---|---|
| AM policy | Npcf_AMPolicyControl for the AMF. |
| SM policy | Npcf_SMPolicyControl for the SMF: PCC rules, session rules and QoS per slice and per subscriber. |
| Policy authorization | Npcf_PolicyAuthorization for application functions: QoS for the media of an application session. |
| Other services | Npcf_BDTPolicyControl, Npcf_UEPolicyControl and an OAM API. |
| Policy configuration | Polls TOSSI NMS every 5 seconds for the policies of each slice and the QoS of each subscriber. |
| Policy changes | Brings established sessions onto a changed policy, at a rate set by `policyNotificationRate`. |
| Observability | Prometheus metrics. |

## What TOSSI adds

These changes are in the git history of this repository, on top of the upstream code.

| Change | Description |
|---|---|
| Mission critical QoS | When an application session names an MCPTT ID, its voice and floor control get 5QI 65, its video 5QI 67, and its SIP signalling (CONTROL media) 5QI 69. These flows get ARP priority level 1. |
| Voice and video updates | An update of an application session (PATCH) no longer fails when parts of a media component are missing. A media component that the session already has keeps its PCC rule, and only its packet filters move to the new ports, so the SMF keeps the call's QoS flows. |
| Rule removal | PCC rules removed when a call ends are sent to the SMF as empty entries, so the SMF releases them and their QoS flows. |
| Stale calls | A new voice or video session on a PDU session replaces the earlier ones, so GBR rules of a call that ended without a termination do not pile up. |
| Media without a mapping | A media type without a 5QI mapping gets 5QI 9 instead of 0. |
| UE lookup by IP | Fixes the lookup of a UE by IP address when several UEs are attached. A request addressed by UE IP no longer fails with PDU_SESSION_NOT_AVAILABLE. |
| NF load | With `enableNfLoadReport`, each NRF heartbeat carries the PCF's CPU load as a percentage of `nfLoadCpus` (or of the container's CPU limit). |
| Log lines | Structured key and value log lines, a start line with version and build, a ready line, and a status line with the number of UE contexts. `TOSSI_STATUS_INTERVAL` sets how often it is written (default 1 minute, 0 turns it off). |
| Shared libraries | Uses [tossi-libs](https://github.com/TOSSI-Foundation/tossi-libs) for OpenAPI models and logging, in place of the separate upstream libraries. |

## Interfaces

| Interface | Service or protocol | Notes |
|---|---|---|
| SBI | `npcf-am-policy-control`, `npcf-smpolicycontrol`, `npcf-policyauthorization`, `npcf-bdtpolicycontrol`, `npcf-ue-policy-control`, `npcf-oam` | Address, port and scheme in `sbi`. |
| SBI (consumer) | NRF, AMF, SMF | The NRF at `nrfUri`. |
| Metrics | Prometheus `/metrics` | Port 8080. |

## Configuration

The PCF is started with a configuration file:

```sh
pcf -cfg <pcf_config_file.yaml>
```

An example file is `factory/pcfcfg.yaml`. The main settings are under `configuration`:

| Key | Use |
|---|---|
| `pcfName` | The name of this PCF. |
| `sbi` | Scheme, addresses, port and TLS files of the SBI server. |
| `serviceList` | The SBI services this PCF offers. |
| `nrfUri` | The NRF. |
| `enableNrfCaching`, `nrfCacheEvictionInterval` | Cache of NRF discovery results. |
| `defaultBdtRefId` | Prefix of background data transfer reference IDs. |
| `policyNotificationRate` | Policy update notifications per second when a change affects established sessions. |
| `webuiUri` | The TOSSI NMS address, with `http://` or `https://`. Default `http://webui:5001`. |
| `enableNfLoadReport`, `nfLoadCpus` | Load in the NRF heartbeat. Optional. |

If TOSSI NMS is served over HTTPS with a private certificate authority, install that CA certificate in the PCF's
trust store.

## Build from source

The module needs [tossi-libs](https://github.com/TOSSI-Foundation/tossi-libs) next to it, because `go.mod` replaces
`github.com/TOSSI-Foundation/Tossi-libs` with `../tossi-libs`. Go 1.26 or later is required.

```sh
git clone https://github.com/TOSSI-Foundation/tossi-libs.git
git clone https://github.com/TOSSI-Foundation/tossi-pcf.git
cd tossi-pcf

make build          # bin/pcf
make test-local     # unit tests
make help           # all targets
```

To stamp the version in the start line, pass it to the linker:

```sh
make build TOSSI_LDFLAGS="-X github.com/TOSSI-Foundation/Tossi-libs/util/logger.version=$(cat VERSION)"
```

The container image is built from the `Dockerfile`. tossi-libs is a second build context:

```sh
docker build --build-context tossilibs=../tossi-libs -t tossi/pcf:$(cat VERSION) .
```

Set `--build-arg DEBUG_TOOLS=true` to add debugging tools to the image.

## Project layout

```text
pcf.go                 entry point
ampolicy/              Npcf_AMPolicyControl API
smpolicy/              Npcf_SMPolicyControl API
policyauthorization/   Npcf_PolicyAuthorization API
bdtpolicy/             Npcf_BDTPolicyControl API
uepolicy/              Npcf_UEPolicyControl API
oam/                   OAM API
callback/              NRF notifications
httpcallback/          notifications from the AMF and SMF
producer/              policy logic behind the APIs
consumer/              clients of the NRF and AMF
context/               PCF and UE contexts
internal/notifyevent/  SM policy update notifications to the SMF
nfregistration/        NRF registration, heartbeat and load report
polling/               policy configuration from TOSSI NMS
factory/               configuration file and examples
metrics/               Prometheus metrics
service/               start-up of the server
util/                  PCC rule and QoS helpers
pcftests/              tests and test data
docs/                  images and security policy
```

## License

Licensed under the Apache License, Version 2.0 (see [LICENSE](LICENSE)). This repository contains code from the
projects listed in References; their copyright notices are kept in the source files and in [NOTICE.txt](NOTICE.txt).

## References

| Project | Use in this repository | Licence |
|---|---|---|
| [SD-Core PCF](https://github.com/omec-project/pcf) (Open Networking Foundation) | Upstream project this repository is forked from | Apache-2.0 |
| [free5GC](https://www.free5gc.org/) | Original code of SD-Core PCF | Apache-2.0 |
| [tossi-libs](https://github.com/TOSSI-Foundation/tossi-libs) | OpenAPI models and clients, logging | Apache-2.0 |
| TOSSI NMS | Source of the policy and QoS configuration | Apache-2.0 |
| [tossi-nrf](https://github.com/TOSSI-Foundation/tossi-nrf) | Registration and discovery of network functions | Apache-2.0 |
| [tossi-smf](https://github.com/TOSSI-Foundation/tossi-smf) | Enforces the SM policies | Apache-2.0 |
| [tossi-mcx](https://github.com/TOSSI-Foundation/tossi-mcx) | Requests mission critical QoS for its calls | Apache-2.0 |
| [Gin](https://github.com/gin-gonic/gin) | HTTP server of the SBI | MIT |
| [gin-contrib/cors](https://github.com/gin-contrib/cors) | CORS handling | MIT |
| [google/uuid](https://github.com/google/uuid) | Identifiers | BSD-3-Clause |
| [Prometheus Go client](https://github.com/prometheus/client_golang) | Metrics | Apache-2.0 |
| [zap](https://go.uber.org/zap) | Logging | MIT |
| [urfave/cli](https://github.com/urfave/cli) | Command line | MIT |
| [go.yaml.in/yaml](https://go.yaml.in/yaml/v4) | Configuration file | Apache-2.0 |
| 3GPP TS 23.501 | System architecture for the 5G System (5GS) | Specification |
| 3GPP TS 23.503 | Policy and charging control framework for the 5G System (5GS); Stage 2 | Specification |
| 3GPP TS 29.507 | 5G System; Access and Mobility Policy Control Service; Stage 3 | Specification |
| 3GPP TS 29.512 | 5G System; Session Management Policy Control Service; Stage 3 | Specification |
| 3GPP TS 29.513 | 5G System; Policy and Charging Control signalling flows and QoS parameter mapping; Stage 3 | Specification |
| 3GPP TS 29.514 | 5G System; Policy Authorization Service; Stage 3 | Specification |
| 3GPP TS 29.554 | 5G System; Background Data Transfer Policy Control Service; Stage 3 | Specification |
| 3GPP TS 29.525 | 5G System; UE Policy Control Service; Stage 3 | Specification |
| 3GPP TS 23.289 | Mission Critical services over 5G System; Stage 2 | Specification |
| 3GPP TS 29.510 | 5G System; Network function repository services; Stage 3 | Specification |
