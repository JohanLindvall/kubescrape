// SPDX-License-Identifier: MIT

package kubemeta

import "testing"

func TestPodAnswersFor(t *testing.T) {
	const staticUID = "3f1c0f8f6f3d1a3f0f4b3f8a9d2e7c55"
	annotated := func(key string) *Pod {
		return &Pod{UID: "api-uid", Annotations: map[string]string{key: staticUID}}
	}
	for _, tc := range []struct {
		name string
		pod  *Pod
		uid  string
		want bool
	}{
		{"own UID", &Pod{UID: "api-uid"}, "api-uid", true},
		{"no UID to check", &Pod{UID: "api-uid"}, "", true},
		{"another pod of that name", &Pod{UID: "api-uid"}, staticUID, false},
		{"config.mirror alone", annotated("kubernetes.io/config.mirror"), staticUID, true},
		{"config.hash alone", annotated("kubernetes.io/config.hash"), staticUID, true},
		{"mirror pod under its API server UID", annotated("kubernetes.io/config.mirror"), "api-uid", true},
		{"mirror of another static pod", annotated("kubernetes.io/config.mirror"), "another-uid", false},
		{"unrelated annotation", annotated("example.com/config.mirror"), staticUID, false},
	} {
		if got := tc.pod.AnswersFor(tc.uid); got != tc.want {
			t.Errorf("%s: AnswersFor(%q) = %v, want %v", tc.name, tc.uid, got, tc.want)
		}
	}
}
