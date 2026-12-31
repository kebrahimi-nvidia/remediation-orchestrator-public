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

// NodeRelease asks for one claimed instance's release. The screentest module
// owns the workflow arguments behind this type, and the touchless seam converts
// across because the touchless package cannot import the screentest module.
type NodeRelease struct {
	DataHall   string
	InstanceID string
	// MachineID is the machine the tick's read found the instance on. The
	// release refuses to act when the instance is on another machine.
	MachineID string
	// Outcome is ReleaseOutcomePassed or ReleaseOutcomeFailed.
	Outcome string
}
