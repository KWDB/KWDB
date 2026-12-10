#!/bin/bash
# Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
#
# This software (KWDB) is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

export PROJ_BASE_DIR
PROJ_BASE_DIR=$(git rev-parse --show-toplevel)

# Pattern 3 (A/B comparison) exports TSBS_UTILS_SH=<session>/harness/utils.sh
# so setup never depends on the checked-out commit's .agents content.
TSBS_UTILS_SH="${TSBS_UTILS_SH:-${PROJ_BASE_DIR}/.agents/skills/tsbs-benchmark/scripts/utils.sh}"
source "${TSBS_UTILS_SH}"

if ! "$QA_DIR"/tsbs_test/setup.sh; then
    die "$QA_DIR/tsbs_test/setup.sh not exist"
fi

# Fixed-window query data needs the vendored tsbs_fix_query_window binary;
# build it once into qa/tsbs_test/bin when the switch is on.
if [ "${QUERY_FIXED_TIME_RANGE:-true}" = "true" ]; then
    ensure_fix_query_window_binary >/dev/null
fi
