// SPDX-License-Identifier: MIT

//go:build azure

package main

import (
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/azurediag"
)

// With one consumer the gate keeps its bare name, which manifests and /readyz
// refer to. With several, each is qualified, or the first hub to poll would
// satisfy the gate for a sibling that cannot be read.
func TestAzureGateName(t *testing.T) {
	one := azurediag.KafkaConfig{
		Brokers: []string{"ns.servicebus.windows.net:9093"}, Topics: []string{"azure"},
	}
	if got := azureGateName([]azurediag.KafkaConfig{one}, one); got != gateAzure {
		t.Fatalf("single-source gate = %q, want the bare %q", got, gateAzure)
	}

	two := azurediag.KafkaConfig{
		Brokers: []string{"ns.servicebus.windows.net:9093"}, Topics: []string{"otherhub"},
	}
	all := []azurediag.KafkaConfig{one, two}
	gotOne, gotTwo := azureGateName(all, one), azureGateName(all, two)
	if gotOne == gotTwo {
		t.Fatalf("both consumers share gate %q: one hub polling would clear the other's", gotOne)
	}
	for _, g := range []string{gotOne, gotTwo} {
		if !strings.HasPrefix(g, gateAzure+"[") || !strings.HasSuffix(g, "]") {
			t.Fatalf("gate %q is not the qualified form", g)
		}
		if !strings.Contains(g, "ns.servicebus.windows.net") {
			t.Fatalf("gate %q does not name its namespace", g)
		}
	}
	if !strings.Contains(gotOne, "azure") || !strings.Contains(gotTwo, "otherhub") {
		t.Fatalf("gates do not name their hubs: %q / %q", gotOne, gotTwo)
	}
}

// -check-config must refuse an unresolvable namespace/connection-string mix.
func TestValidateAzureFlagsRejectsAmbiguousNamespaces(t *testing.T) {
	restore := func(on bool, ns, conn, start string) {
		*azureOn, *azureNamespace, *azureConnFile, *azureStart = on, ns, conn, start
	}
	defer restore(*azureOn, *azureNamespace, *azureConnFile, *azureStart)

	restore(true, "a.example,b.example", "/etc/cs1", "end")
	err := validateAzureFlags()
	if err == nil || !strings.Contains(err.Error(), "at most one namespace") {
		t.Fatalf("err = %v, want a refusal naming the ambiguity", err)
	}

	// One namespace alongside connection strings is the legal override.
	restore(true, "a.example", "/etc/cs1", "end")
	if err := validateAzureFlags(); err != nil {
		t.Fatalf("a single namespace override was refused: %v", err)
	}

	// Several namespaces with no connection string is the managed-identity shape.
	restore(true, "a.example,b.example", "", "end")
	if err := validateAzureFlags(); err != nil {
		t.Fatalf("the managed-identity namespace list was refused: %v", err)
	}
}

// The flag check and source resolution must refuse a bad namespace setting with the same
// message.
func TestAzureNamespaceRefusalsAgree(t *testing.T) {
	defer func(on bool, ns, conn string) { *azureOn, *azureNamespace, *azureConnFile = on, ns, conn }(*azureOn, *azureNamespace, *azureConnFile)
	*azureOn = true
	for name, tc := range map[string]struct{ namespaces, files, want string }{
		"ambiguous":                 {"a.example,b.example", "/does/not/exist", "at most one namespace"},
		"neither":                   {"", "", "-azure-eventhub-connection-string-file"},
		"blank":                     {" , ", ",", "-azure-eventhub-connection-string-file"},
		"no host":                   {"sb://", "", "-azure-eventhub-connection-string-file"},
		"one of two without a host": {"a.example,sb://", "", "-azure-eventhub-connection-string-file"},
	} {
		t.Run(name, func(t *testing.T) {
			*azureNamespace, *azureConnFile = tc.namespaces, tc.files
			flagErr := validateAzureFlags()
			_, resolveErr := azurediag.ResolveSources(azurediag.SourceSpec{
				Namespaces:            strings.Split(tc.namespaces, ","),
				ConnectionStringFiles: strings.Split(tc.files, ","),
				Group:                 *azureGroup,
			}, nil)
			if flagErr == nil || resolveErr == nil || flagErr.Error() != resolveErr.Error() {
				t.Fatalf("the checks disagree:\n  flags:   %v\n  resolve: %v", flagErr, resolveErr)
			}
			if !strings.Contains(flagErr.Error(), tc.want) {
				t.Errorf("err = %v, want it to name %q", flagErr, tc.want)
			}
		})
	}
}

// -check-config must refuse an empty group: kgo only refuses it once the
// consumer opens, as a repeated Warn and a gate that never clears.
func TestValidateAzureFlagsRejectsAnEmptyGroup(t *testing.T) {
	defer func(on bool, ns, group string) { *azureOn, *azureNamespace, *azureGroup = on, ns, group }(*azureOn, *azureNamespace, *azureGroup)
	*azureOn, *azureNamespace, *azureGroup = true, "a.example", ""
	if err := validateAzureFlags(); err == nil || !strings.Contains(err.Error(), "-azure-eventhub-group") {
		t.Fatalf("err = %v, want a refusal naming -azure-eventhub-group", err)
	}
	*azureOn = false // the group is not read when the pipeline is off
	if err := validateAzureFlags(); err != nil {
		t.Fatalf("an empty group was refused with -azure-diagnostics off: %v", err)
	}
}
