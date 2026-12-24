// SPDX-License-Identifier: MIT

package scrape

import "github.com/JohanLindvall/kubescrape/internal/services"

// portOutcome is what an annotation door's port walk decided about one entry of a
// prometheus.io/port list, or about one declared port standing in for it.
type portOutcome uint8

const (
	portServed     portOutcome = iota // resolves to port, which becomes a target
	portUnresolved                    // names a port no container of the pod declares
	portNotTCP                        // not named by an annotation, and not declared as TCP
	portOutOfRange                    // port is outside 1-65535
	portDuplicate                     // port was already served by an earlier step
	portCapped                        // the door already produced MaxPortsPerPod targets

	// The Service door only, whose walk has two halves: which SERVICE ports the
	// entries select, then what each selected one is on this pod.
	portUnselected // no Service port has this name or number
	portReselected // svcPort was already selected by an earlier entry
	portSelected   // svcPort is selected; replaced by one of the above on the pod
)

// portStep is one decision of that walk.
type portStep struct {
	entry    string // the annotation entry; empty for a declared port
	portName string // the container port's name, when a name was declared or resolved
	svcPort  services.Port
	port     int32
	protocol string // the declared port's
	outcome  portOutcome
	repeats  int // how many later, identical entries were folded into this one
}

// portTrace records the port walk's decisions for /v1/explain, so that serving
// and explaining share one walk.
//
// A nil trace is the served path, and every method is a no-op on it. Under a
// trace the walk continues past the points where the served one stops, and folds
// repeated entries into their first occurrence; neither may change which ports
// are served.
type portTrace struct {
	steps []portStep
	first map[string]int // entry -> index of its first step
	next  int            // where settle resumes looking for a selected step
}

func (t *portTrace) record(st portStep) {
	if t != nil {
		t.steps = append(t.steps, st)
	}
}

// repeated reports whether entry was walked before, counting it against its
// first step; otherwise the next step recorded is that entry's first. The lists
// are tenant-authored and can hold thousands of entries, so a repeat must not
// cost a step.
func (t *portTrace) repeated(entry string) bool {
	if t == nil {
		return false
	}
	if i, dup := t.first[entry]; dup {
		t.steps[i].repeats++
		return true
	}
	if t.first == nil {
		t.first = map[string]int{}
	}
	t.first[entry] = len(t.steps)
	return false
}

// settle says what the next selected Service port became on the pod. The door
// resolves its ports in selection order, so the two pair up by position.
func (t *portTrace) settle(outcome portOutcome, port int32) {
	if t == nil {
		return
	}
	for t.steps[t.next].outcome != portSelected {
		t.next++
	}
	t.steps[t.next].outcome, t.steps[t.next].port = outcome, port
	t.next++
}

// servedBy returns the step that serves a pod port.
func (t *portTrace) servedBy(port int32) portStep {
	for _, st := range t.steps {
		if st.outcome == portServed && st.port == port {
			return st
		}
	}
	return portStep{}
}
