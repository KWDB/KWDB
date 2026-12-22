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

package client

import (
	"context"

	pb "gitee.com/kwbasedb/kwbase/pkg/sql/mlagent/serverpb"
	"gitee.com/kwbasedb/kwbase/pkg/util/contextutil"
)

// KPredict dispatches a kpredict call. The KPrediction service is defined
// in predict.proto and serves the kwdbml.predict builtin when a model is
// served via the agent.
func (ml MLGRPCClient) KPredict(
	ctx context.Context, req *pb.KPredictRequest,
) (*pb.KPredictResponse, error) {
	res, cli, err := ml.newKPredictionServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.KPredictResponse
	err = contextutil.RunWithTimeout(ctx, "ml inferencing predict", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.KPredict(ctx, req)
		return rpcErr
	})
	return resp, err
}
