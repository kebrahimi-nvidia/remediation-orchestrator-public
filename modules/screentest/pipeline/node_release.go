// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import "errors"

// Release outcomes. The outcome says what screening concluded about the node.
// They live here so the touchless package can name them, because it cannot
// import the screentest module.
const (
	ReleaseOutcomePassed = "passed"
	ReleaseOutcomeFailed = "failed"
)

// ErrReleaseOpen is the answer to a release start when a release for the same
// instance is still running. The request is already being honored.
var ErrReleaseOpen = errors.New("a release for this instance is already running")
