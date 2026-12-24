// SPDX-License-Identifier: MIT

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
)

// The kubelet kills whatever is left of the shutdown when the grace period ends. The
// goldens show what the default chart values render to.
func TestShutdownBudgetFitsTheTerminationGraceOfTheManifests(t *testing.T) {
	// For what the budget does not cover: noticing the signal and exiting.
	const margin = 5 * time.Second
	files, err := filepath.Glob("../../deploy/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, golden := range []string{"default", "everything"} {
		files = append(files, "../../internal/chartcheck/testdata/golden/"+golden+".yaml")
	}
	workloads := map[string]int{}
	for _, file := range files {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for doc := range strings.SplitSeq(string(b), "\n---") {
			var w struct {
				Kind string
				Spec struct{ Template corev1.PodTemplateSpec }
			}
			// Other kinds do not fit the shape.
			if yaml.Unmarshal([]byte(doc), &w) != nil || !runsAgent(w.Spec.Template.Spec) {
				continue
			}
			workloads[filepath.Base(filepath.Dir(file))+" "+w.Kind]++
			grace := 30 * time.Second // the default of Kubernetes
			if s := w.Spec.Template.Spec.TerminationGracePeriodSeconds; s != nil {
				grace = time.Duration(*s) * time.Second
			}
			if grace < lifecycle.Budget+margin {
				t.Errorf("%s: the %s has a termination grace period of %v; the shutdown takes up to %v and needs %v beside it",
					file, w.Kind, grace, lifecycle.Budget, margin)
			}
		}
	}
	for _, source := range []string{"deploy", "golden"} {
		for _, kind := range []string{"DaemonSet", "Deployment", "StatefulSet"} {
			if workloads[source+" "+kind] == 0 {
				t.Errorf("found no %s of the agent in %s; the check would pass vacuously", kind, source)
			}
		}
	}
}

func runsAgent(pod corev1.PodSpec) bool {
	return slices.ContainsFunc(pod.Containers, func(c corev1.Container) bool {
		return slices.Contains(c.Command, "/kubescrape-agent")
	})
}
