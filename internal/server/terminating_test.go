// SPDX-License-Identifier: MIT

package server

import (
	"net/http"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// upsertWebPod stores addPod's annotated pod, optionally marked for deletion.
// The resourceVersion must change, or the store treats the upsert as a resync.
func upsertWebPod(st *store.Store, rv string, deletionTS *metav1.Time) {
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "web-abc-xyz",
			Namespace:         "default",
			UID:               types.UID("pod-uid"),
			ResourceVersion:   rv,
			DeletionTimestamp: deletionTS,
			Labels:            map[string]string{"app": "web"},
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   "9090",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node1",
			Containers: []corev1.Container{{Name: "app", Image: "img"}},
		},
		Status: corev1.PodStatus{
			// A draining pod reports Running, with its IP and Ready, until the
			// kubelet has torn it down.
			Phase:      corev1.PodRunning,
			PodIP:      "10.1.2.3",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "app",
				ContainerID: "containerd://cafe01",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	})
}

func nodeTargets(t *testing.T, url string) []kubemeta.ScrapeTarget {
	t.Helper()
	var resp struct {
		Targets []kubemeta.ScrapeTarget `json:"targets"`
	}
	getJSON(t, url, http.StatusOK, &resp)
	return resp.Targets
}

// Scraping a draining pod only yields up=0 on every rollout, so it leaves the
// targets, as in Prometheus. It must stay resolvable, because its last log
// lines are still being shipped.
func TestTerminatingPodLeavesTargetsButStaysResolvable(t *testing.T) {
	st := store.New(time.Minute)
	upsertWebPod(st, "1", nil)
	srv := testServer(t, st, closedChan())

	if got := nodeTargets(t, srv.URL+"/v1/nodes/node1/targets"); len(got) != 1 {
		t.Fatalf("live pod targets = %+v, want 1", got)
	}

	// A graceful delete: deletionTimestamp set, phase unchanged.
	deletionTS := metav1.NewTime(time.Now())
	upsertWebPod(st, "2", &deletionTS)

	if got := nodeTargets(t, srv.URL+"/v1/nodes/node1/targets"); len(got) != 0 {
		t.Fatalf("terminating pod still yields targets: %+v", got)
	}

	// Every lookup still resolves it, with the timestamp served and the
	// tombstone marker unset.
	var md kubemeta.ContainerMetadata
	getJSON(t, srv.URL+"/v1/containers/cafe01", http.StatusOK, &md)
	if md.Pod.Name != "web-abc-xyz" || md.Container.Name != "app" {
		t.Fatalf("container lookup of a terminating pod = %+v", md)
	}
	if md.Pod.DeletionTimestamp == nil || !md.Pod.DeletionTimestamp.Equal(deletionTS.UTC()) {
		t.Errorf("deletionTimestamp = %v, want %v", md.Pod.DeletionTimestamp, deletionTS.UTC())
	}
	if md.Pod.DeletedAt != nil {
		t.Errorf("DeletedAt must stay nil until the pod is actually gone: %v", md.Pod.DeletedAt)
	}
	if !md.Pod.Ready {
		t.Error("Ready must mirror the PodReady condition, which a draining pod still reports")
	}

	var pod kubemeta.Pod
	getJSON(t, srv.URL+"/v1/pods/default/web-abc-xyz", http.StatusOK, &pod)
	if pod.UID != "pod-uid" {
		t.Errorf("pod-name lookup = %+v", pod)
	}
	getJSON(t, srv.URL+"/v1/pod-uids/pod-uid", http.StatusOK, &pod)
	if pod.Name != "web-abc-xyz" {
		t.Errorf("pod-uid lookup = %+v", pod)
	}
}

// A not-ready pod is still scraped, as in Prometheus: its metrics show why it
// is unhealthy.
func TestNotReadyPodStillYieldsTargets(t *testing.T) {
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sick", Namespace: "default", UID: types.UID("sick-uid"), ResourceVersion: "1",
			Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"},
		},
		Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{Name: "app"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.1.2.9",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		},
	})
	srv := testServer(t, st, closedChan())

	if got := nodeTargets(t, srv.URL+"/v1/nodes/node1/targets"); len(got) != 1 {
		t.Fatalf("not-ready pod targets = %+v, want 1", got)
	} else if got[0].Pod.Ready {
		t.Errorf("pod on the target should report Ready=false: %+v", got[0].Pod)
	}
}
