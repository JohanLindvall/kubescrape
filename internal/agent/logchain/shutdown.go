// SPDX-License-Identifier: MIT

package logchain

import "time"

// ShutdownFlushBudget bounds a log producer's final flush. It must stay below the limit
// of lifecycle.Producers, the stage that waits for it.
const ShutdownFlushBudget = 10 * time.Second
