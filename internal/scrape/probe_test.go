// SPDX-License-Identifier: MIT

package scrape

import (
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
)

// An endpoint with neither port nor targetPort must not match an unnamed
// service port by "" == "". prometheus-operator would instead scrape every
// port; kubescrape deliberately yields none and reports it as "port(unset)" in
// Ignored.
func TestMonitorEmptyEndpointNoTarget(t *testing.T) {
	pod := basePod()
	svc := &services.Service{
		Name: "svc", Namespace: "default", UID: "u",
		Ports: []services.Port{{Name: "", Port: 80, TargetPortNum: 9090}}, // unnamed service port
	}
	ts := MonitorTargets(pod, svc, "mon/m", servicemonitors.Endpoint{}) // empty endpoint
	if len(ts) != 0 {
		t.Fatalf("empty ServiceMonitor endpoint produced a phantom target %q via the unnamed service port; want none", ts[0].URL)
	}
}
