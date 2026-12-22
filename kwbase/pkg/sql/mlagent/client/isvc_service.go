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

// CreateIsvc asks the agent to deploy a model. The request body carries
// the model spec (name, version, framework, ...) and the filter that
// selects the row from the agent's model registry.
func (ml MLGRPCClient) CreateIsvc(
	ctx context.Context, req *pb.CreateIsvcRequest,
) (*pb.CreateIsvcResponse, error) {
	res, cli, err := ml.newIsvcServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CreateIsvcResponse
	err = contextutil.RunWithTimeout(ctx, "ml isvc create", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.CreateIsvc(ctx, req)
		return rpcErr
	})
	return resp, err
}

// GetIsvc fetches the current deployment status of a model.
func (ml MLGRPCClient) GetIsvc(
	ctx context.Context, req *pb.GetIsvcRequest,
) (*pb.GetIsvcResponse, error) {
	res, cli, err := ml.newIsvcServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.GetIsvcResponse
	err = contextutil.RunWithTimeout(ctx, "ml isvc get", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.GetIsvc(ctx, req)
		return rpcErr
	})
	return resp, err
}

// GetBatchIsvc fetches the status of many models at once. The planner
// uses this to refresh kwdbml.ml_models.status before show_models().
func (ml MLGRPCClient) GetBatchIsvc(
	ctx context.Context, req *pb.GetBatchIsvcRequest,
) (*pb.GetBatchIsvcResponse, error) {
	res, cli, err := ml.newIsvcServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.GetBatchIsvcResponse
	err = contextutil.RunWithTimeout(ctx, "ml isvc get batch", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.GetBatchIsvc(ctx, req)
		return rpcErr
	})
	return resp, err
}

// DeleteIsvc asks the agent to tear down a deployment.
func (ml MLGRPCClient) DeleteIsvc(ctx context.Context, req *pb.DeleteIsvcRequest) error {
	res, cli, err := ml.newIsvcServiceClient()
	if err != nil {
		return err
	}
	defer res.release()
	return contextutil.RunWithTimeout(ctx, "ml isvc delete", mlClientTimeout, func(ctx context.Context) error {
		_, rpcErr := cli.DeleteIsvc(ctx, req)
		return rpcErr
	})
}

// GetResources reports K8s cluster resource usage.
func (ml MLGRPCClient) GetResources(
	ctx context.Context, req *pb.GetResourcesRequest,
) (*pb.GetResourcesResponse, error) {
	res, cli, err := ml.newIsvcServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.GetResourcesResponse
	err = contextutil.RunWithTimeout(ctx, "ml isvc get resources", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.GetResources(ctx, req)
		return rpcErr
	})
	return resp, err
}
