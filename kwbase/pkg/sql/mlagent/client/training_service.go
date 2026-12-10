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
	"github.com/cockroachdb/errors"
)

// Heartbeat sends a heartbeat request and returns the agent's version info.
func (ml MLGRPCClient) Heartbeat(ctx context.Context) (*pb.HeartbeatResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, errors.Newf("failed to connect to ML training service: %v", err)
	}
	defer res.release()
	var resp *pb.HeartbeatResponse
	err = contextutil.RunWithTimeout(ctx, "ml training heartbeat", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.Heartbeat(ctx, &pb.Empty{})
		return rpcErr
	})
	return resp, err
}

// Train dispatches a training job.
func (ml MLGRPCClient) Train(
	ctx context.Context, req *pb.TrainingRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training train", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.Train(ctx, req)
		return rpcErr
	})
	return resp, err
}

// PostTrain ...
func (ml MLGRPCClient) PostTrain(ctx context.Context, req *pb.PostTrainingRequest) error {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return err
	}
	defer res.release()
	return contextutil.RunWithTimeout(ctx, "ml training post train", mlClientTimeout, func(ctx context.Context) error {
		_, rpcErr := cli.PostTrain(ctx, req)
		return rpcErr
	})
}

// Evaluate dispatches an evaluation job.
func (ml MLGRPCClient) Evaluate(
	ctx context.Context, req *pb.EvaluationRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training evaluate", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.Evaluate(ctx, req)
		return rpcErr
	})
	return resp, err
}

// PostEvaluate ...
func (ml MLGRPCClient) PostEvaluate(ctx context.Context, req *pb.PostEvaluationRequest) error {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return err
	}
	defer res.release()
	return contextutil.RunWithTimeout(ctx, "ml training post evaluate", mlClientTimeout, func(ctx context.Context) error {
		_, rpcErr := cli.PostEvaluate(ctx, req)
		return rpcErr
	})
}

// BatchPredict dispatches a batch prediction job.
func (ml MLGRPCClient) BatchPredict(
	ctx context.Context, req *pb.BatchPredictRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training batch predict", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.BatchPredict(ctx, req)
		return rpcErr
	})
	return resp, err
}

// PostBatchPredict ...
func (ml MLGRPCClient) PostBatchPredict(
	ctx context.Context, req *pb.PostBatchPredictRequest,
) error {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return err
	}
	defer res.release()
	return contextutil.RunWithTimeout(ctx, "ml training post batch predict", mlClientTimeout, func(ctx context.Context) error {
		_, rpcErr := cli.PostBatchPredict(ctx, req)
		return rpcErr
	})
}

// FineTune dispatches a fine-tune job.
func (ml MLGRPCClient) FineTune(
	ctx context.Context, req *pb.FineTuneRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training fine tune", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.FineTune(ctx, req)
		return rpcErr
	})
	return resp, err
}

// PostFineTune ...
func (ml MLGRPCClient) PostFineTune(ctx context.Context, req *pb.PostFineTuneRequest) error {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return err
	}
	defer res.release()
	return contextutil.RunWithTimeout(ctx, "ml training post fine tune", mlClientTimeout, func(ctx context.Context) error {
		_, rpcErr := cli.PostFineTune(ctx, req)
		return rpcErr
	})
}

// CheckJobStatus asks the agent for the latest status of one or more jobs.
func (ml MLGRPCClient) CheckJobStatus(
	ctx context.Context, req *pb.JobRequest,
) (*pb.JobStatusResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.JobStatusResponse
	err = contextutil.RunWithTimeout(ctx, "ml training check job status", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.CheckJobStatus(ctx, req)
		return rpcErr
	})
	return resp, err
}

// DeleteJobs asks the agent to forget a job (used by remove_job).
func (ml MLGRPCClient) DeleteJobs(
	ctx context.Context, req *pb.JobRequest,
) (*pb.JobStatusResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.JobStatusResponse
	err = contextutil.RunWithTimeout(ctx, "ml training delete jobs", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.DeleteJobs(ctx, req)
		return rpcErr
	})
	return resp, err
}

// CancelJob cancels a running job.
func (ml MLGRPCClient) CancelJob(
	ctx context.Context, req *pb.CancelJobRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training cancel job", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.CancelJob(ctx, req)
		return rpcErr
	})
	return resp, err
}

// Cleanup ...
func (ml MLGRPCClient) Cleanup(
	ctx context.Context, req *pb.CleanupRequest,
) (*pb.CommonResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.CommonResponse
	err = contextutil.RunWithTimeout(ctx, "ml training cleanup", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.Cleanup(ctx, req)
		return rpcErr
	})
	return resp, err
}

// GetJobResources ...
func (ml MLGRPCClient) GetJobResources(
	ctx context.Context, req *pb.JobResourcesRequest,
) (*pb.JobResourcesResponse, error) {
	res, cli, err := ml.newTrainingServiceClient()
	if err != nil {
		return nil, err
	}
	defer res.release()
	var resp *pb.JobResourcesResponse
	err = contextutil.RunWithTimeout(ctx, "ml training get job resources", mlClientTimeout, func(ctx context.Context) error {
		var rpcErr error
		resp, rpcErr = cli.GetJobResources(ctx, req)
		return rpcErr
	})
	return resp, err
}
