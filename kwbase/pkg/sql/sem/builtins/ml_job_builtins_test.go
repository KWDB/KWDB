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

package builtins

import (
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/security"
	"gitee.com/kwbasedb/kwbase/pkg/sql/mlagent"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
)

var testJobTestCases = []mlTestCase{
	{
		`INSERT INTO kwdbml.ml_models (id, schema, name, description, problem_type, features, target, framework,
			runtime, creator, created, last_updated, active_version_id, status) 
		VALUES ('10000000000000000000000000000000', 'public', 'powergen', '', 'r', 
		'[{"name":"Current_Phase_Average", "type":"float"}, {"name":"Weather_Temperature_Celsius", "type":"float"}]',
		'[{"name":"prediction", "type":"float"}]',	'tensorflow_2.9', 'python_3.10', 'root', now(), now(),
		'10000000000000000000000000000001','{"status": "Initializing"}');`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_model_versions(id, model_id, version, creator, created, 
		metrics, description, entity, md5)
		VALUES ('10000000000000000000000000000001', '10000000000000000000000000000000', 1, 'root', now(), 
		null, '', b'entity.v1', '');`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_jobs (id, model_id, model_version_id, training_pipeline_id, creator, created,
		job_type, job_status, job_input, settings)
		VALUES ('00000000000000000000000000000001', '10000000000000000000000000000000', '10000000000000000000000000000001', NULL, 'root', now(), 'EVALUATE', 'PENDING', '{}', NULL);`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_training_pipelines (id, schema, name, description, problem_type, features, target,
							framework, runtime, creator, created, pipeline_entity, pipeline_md5)
		VALUES ('20000000000000000000000000000001', 'public', 'powergenpipeline1', '', 'r', 
		'[{"name":"Current_Phase_Average", "type":"float"}, {"name":"Weather_Temperature_Celsius", "type":"float"}]', 
		'[{"name":"prediction", "type":"float"}]', 
		'tensorflow_2.9', 'python_3.10', 	'testuser', now(), b'pipeline_entity2', '');`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_jobs (id, model_id, model_version_id, training_pipeline_id, creator, created,
		job_type, job_status, job_input, settings)
		VALUES ('00000000000000000000000000000002', NULL, NULL, '20000000000000000000000000000001', 'testuser', now(), 'TRAIN', 'RUNNING', '{}', NULL);`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_jobs (id, model_id, model_version_id, training_pipeline_id, creator, created,
		job_type, job_status, job_input, settings)
		VALUES ('` + mlagent.TestErrorJobID + `', '10000000000000000000000000000000', '10000000000000000000000000000001', NULL, 'testuser', now(), 'BATCH_PREDICT', 'PENDING', '{}', NULL);`,
		[][]string{},
		"",
		security.RootUser,
	},
	{
		`INSERT INTO kwdbml.ml_jobs (id, model_id, model_version_id, training_pipeline_id, creator, created,
		job_type, job_status, job_input, settings)
		VALUES ('` + mlagent.TestNullJobID + `', NULL, NULL, '20000000000000000000000000000001', 'testuser', now(), 'TRAIN', 'RUNNING', '{}', NULL);`,
		[][]string{},
		"",
		security.RootUser,
	},
}

func TestMLShowOneJob(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var testCases = []mlTestCase{}
	cases := []mlTestCase{baseCases[1]}
	cases = append(cases, testJobTestCases...)
	cases = append(cases, testCases...)
	doTest(t, cases)
}
