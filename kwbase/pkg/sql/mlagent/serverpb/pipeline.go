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

package serverpb

const (
	// MLUser is for training service.
	MLUser = "kwdbmlusr"
	// MLDefaultDB is default db for connection of MLUser.
	MLDefaultDB = "defaultdb"
	// JobTypeTrain is type for training model.
	JobTypeTrain = "TRAIN"
	// JobTypeEvaluate is type for evaluate model.
	JobTypeEvaluate = "EVALUATE"
	// JobTypeBatchPredict is type for batch predict model.
	JobTypeBatchPredict = "BATCH_PREDICT"
	// JobTypeFineTune is type for fine-tuning model.
	JobTypeFineTune = "FINE_TUNE"

	// JobStatusPending is for jobs that have been created but on which work has
	// not yet started.
	JobStatusPending = "PENDING"
	// JobStatusRunning is for jobs that are currently in progress.
	JobStatusRunning = "RUNNING"
	// JobStatusSucceeded is for jobs that have successfully completed.
	JobStatusSucceeded = "SUCCEEDED"
	// JobStatusFailed is for jobs that failed.
	JobStatusFailed = "FAILED"
	// JobStatusCanceled is for jobs that were explicitly canceled by the user and
	// cannot be resumed.
	JobStatusCanceled = "CANCELED"
	// JobStatusUnknown is for jobs that have error on check job status
	JobStatusUnknown = "N/A"

	// OutputTableActionReplace is the action of delete existing data in the table.
	OutputTableActionReplace = "REPLACE"
	// OutputTableActionAppend is the action of append data in the table.
	OutputTableActionAppend = "APPEND"
	// OutputTableActionError is the action of return error on existing data in the table.
	OutputTableActionError = "ERROR"
)

// JobTypeMap used to check if job type is supported.
var JobTypeMap = map[string]struct{}{
	JobTypeTrain:        {},
	JobTypeEvaluate:     {},
	JobTypeBatchPredict: {},
	JobTypeFineTune:     {},
}

// JobStatusMap used to check if job status is supported.
var JobStatusMap = map[string]struct{}{
	JobStatusPending:   {},
	JobStatusRunning:   {},
	JobStatusSucceeded: {},
	JobStatusFailed:    {},
	JobStatusCanceled:  {},
}

// OutputTableAction used to check if output action is supported.
var OutputTableAction = map[string]struct{}{
	OutputTableActionReplace: {},
	OutputTableActionAppend:  {},
	OutputTableActionError:   {},
}
