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

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/status"
)

var _ error = (*Error)(nil)

// Error implements the error interface.
func (e *Error) Error() string {
	return fmt.Sprintf("ml error: code=%d msg=%s", e.Code, e.Message)
}

// NewError creates an error with a code.
func NewError(code Code, msg string) error {
	return &Error{
		Code:    code,
		Message: msg,
	}
}

// MatchErrorCode check error code.
func MatchErrorCode(err error, code Code) bool {
	errCode := GetCodeInternal(err, ComputeDefaultCode)

	return errCode == code
}

// GetCodeInternal get error code.
func GetCodeInternal(err error, computeDefaultCode func(err error) (code Code)) Code {
	code := Code_Uncategorized

	var c *Error

	if ok := errors.Is(err, c); ok {
		code = c.Code
	} else if newCode := computeDefaultCode(err); newCode != Code_Uncategorized {
		code = newCode
	}

	if c := errors.Unwrap(err); c != nil {
		innerCode := GetCodeInternal(c, computeDefaultCode)
		code = combineCodes(innerCode, code)
	}

	return code
}

// ComputeDefaultCode compute error code.
func ComputeDefaultCode(err error) Code {
	var mlError *Error
	if ok := errors.As(err, &mlError); ok {
		return mlError.Code
	}

	msg := status.Convert(err).Message()
	if matchCode(msg, Code_ModelVersionNotExist) {
		return Code_ModelVersionNotExist
	}

	return Code_Uncategorized
}

func combineCodes(innerCode, outerCode Code) Code {
	if outerCode == Code_Uncategorized {
		return innerCode
	}

	if innerCode != Code_Uncategorized {
		return innerCode
	}

	return outerCode
}

func matchCode(message string, code Code) bool {
	return strings.Contains(message, fmt.Sprintf("ml error: code=%d msg=", code))
}
