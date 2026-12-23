// SPDX-License-Identifier: MIT

package logchain

import "time"

// ShutdownFlushBudget bounds a log producer's final flush. It must leave room
// in the pod's termination grace period for the exports that follow.
const ShutdownFlushBudget = 10 * time.Second
