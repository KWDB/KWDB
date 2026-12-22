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

package mlmgt

import (
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/settings"
	"gitee.com/kwbasedb/kwbase/pkg/util/metric"
)

const metricsSampleInterval = 10 * time.Second

func getMetricMeta(meta metric.Metadata, internal bool) metric.Metadata {
	if internal {
	}

	return meta
}

// MLPredictMetrics contains pointers to the metrics of ML prediction.
type MLPredictMetrics struct {
	OnlinePredictTotalCount   *metric.Counter
	OnlinePredictSuccessCount *metric.Counter
	OnlinePredictResponseTime *metric.Histogram
}

// MetricStruct implements the metrics.Struct interface.
func (MLPredictMetrics) MetricStruct() {}

var _ metric.Struct = MLPredictMetrics{}

// MakeMLPredictMetrics make ml predict metrics.
func MakeMLPredictMetrics() *MLPredictMetrics {
	prefix := "ml.predict"

	// ML predict metrics counter names.
	MetaOnlinePredictTotalCount := metric.Metadata{
		Name:        prefix + ".total.count",
		Help:        "Number of predictions",
		Measurement: "Predictions",
		Unit:        metric.Unit_COUNT,
	}
	MetaOnlinePredictSuccessCount := metric.Metadata{
		Name:        prefix + ".success.count",
		Help:        "Number of success predictions",
		Measurement: "Predictions",
		Unit:        metric.Unit_COUNT,
	}
	MetaOnlinePredictResponseTime := metric.Metadata{
		Name:        prefix + ".response.latency",
		Help:        "Number of avg response latency",
		Measurement: "Time",
		Unit:        metric.Unit_NANOSECONDS,
	}

	return &MLPredictMetrics{
		OnlinePredictTotalCount:   metric.NewCounter(MetaOnlinePredictTotalCount),
		OnlinePredictSuccessCount: metric.NewCounter(MetaOnlinePredictSuccessCount),
		OnlinePredictResponseTime: metric.NewLatency(getMetricMeta(MetaOnlinePredictResponseTime, false),
			metricsSampleInterval),
	}
}

// Enabled used to turn on/off ml component.
var Enabled = settings.RegisterPublicBoolSetting(
	"ml.enabled",
	"set to true will initialize ml related tables and user",
	false,
)
