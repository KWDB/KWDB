// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software is the confidential and proprietary information of Shanghai Yunxi Technology Co, Ltd.
// You shall not disclose such confidential information and shall use it only in accordance with
// the terms of the license agreement you entered into with Shanghai Yunxi Technology Co, Ltd.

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
