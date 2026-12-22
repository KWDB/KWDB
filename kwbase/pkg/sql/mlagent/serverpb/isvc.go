// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

/*
Package serverpb defines the serverpb features.
*/
package serverpb

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// Unknown is unknown status
	Unknown = "N/A"

	// StatusIsvcReady is ready status.
	StatusIsvcReady = "Ready"
	// StatusIsvcInitializing is initializing status.
	StatusIsvcInitializing = "Initializing"
	// StatusIsvcError is error status.
	StatusIsvcError = "Error"

	// ServicePrefix is inference service pod prefix.
	ServicePrefix = ""

	// MaxServiceNameLength is inference service name length limit.
	MaxServiceNameLength = 28

	// ResourceTypeModel define resource type model.
	ResourceTypeModel = "model"

	// ResourceTypeJob define resource type job.
	ResourceTypeJob = "job"
)

// PredictParam define predict param struct.
type PredictParam struct {
	Instances [][]interface{} `json:"instances,omitempty"`
	Header    []string        `json:"header,omitempty"`
}

// NewReadyStatus create a ready status.
func NewReadyStatus() *IsvcStatus {
	return &IsvcStatus{Status: StatusIsvcReady}
}

// NewUnknownStatus create a unknown status.
func NewUnknownStatus(message string) *IsvcStatus {
	return &IsvcStatus{Status: Unknown, Message: message}
}

// NewInitializeStatus create a initializing status.
func NewInitializeStatus(message string) *IsvcStatus {
	return &IsvcStatus{Status: StatusIsvcInitializing, Message: message}
}

// NewErrorStatus create a error status.
func NewErrorStatus(message string) *IsvcStatus {
	return &IsvcStatus{Status: StatusIsvcError, Message: message}
}

// AddPodsStatus add a pod status.
func (x *IsvcStatus) AddPodsStatus(podStatus ...*PodStatus) {
	x.PodStatus = append(x.PodStatus, podStatus...)
}

// IsReady check status is ready.
func (x *IsvcStatus) IsReady() bool {
	return x.Status == StatusIsvcReady
}

// IsError check status is error.
func (x *IsvcStatus) IsError() bool {
	return x.Status == StatusIsvcError
}

// IsPending check status is pending.
func (x *IsvcStatus) IsPending() bool {
	if x.IsReady() || x.IsError() {
		return false
	}

	for _, podStatus := range x.PodStatus {
		if podStatus.Status != "Pending" {
			return false
		}
	}

	return true
}

// CheckError check status have a error.
func (x *IsvcStatus) CheckError() bool {
	if x.IsReady() {
		return false
	}

	for _, podStatus := range x.PodStatus {
		if podStatus.Status == "Error" {
			x.Status = StatusIsvcError
			x.Message = fmt.Sprintf("%s have a error", podStatus.Name)

			return true
		}
	}

	return false
}

// JSONString marshal json to string.
func (x *IsvcStatus) JSONString() string {
	JSON, err := json.Marshal(x)
	if err != nil {
		return fmt.Sprintf(`{"Status":"%s","Message":"%s"}`, StatusIsvcError, err.Error())
	}

	return string(JSON)
}

// GenIsvcName generate inference service name.
func (m *ModelSpec) GenIsvcName() string {
	name := strings.ReplaceAll(m.ModelName, "_", "-")

	return fmt.Sprintf("%s%s-%s", ServicePrefix, name, m.ModelVersion)
}
