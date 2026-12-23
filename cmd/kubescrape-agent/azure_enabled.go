// SPDX-License-Identifier: MIT

//go:build azure

package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/JohanLindvall/kubescrape/internal/agent/azurediag"
	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// azureBuilt: see buildtags.go for the pair.
const azureBuilt = true

// gateAzure is satisfied once the Event Hubs reader has proved that it can work
// (azurediag.Config.Ready).
const gateAzure = "azure-eventhub"

// validateAzureFlags checks the -azure-* flags before anything is acquired.
func validateAzureFlags() error {
	if err := azurediag.ValidateStartMode(*azureStart); err != nil {
		return err
	}
	if *azureOn && *azureNamespace == "" && *azureConnFile == "" {
		return errors.New("-azure-diagnostics is set but neither -azure-eventhub-namespace nor -azure-eventhub-connection-string-file is")
	}
	// kgo refuses an empty group only when the consumer opens, after a rollout.
	if *azureOn {
		if err := azurediag.ValidateGroup(*azureGroup); err != nil {
			return err
		}
	}
	// Only the shape: the rest of ResolveSources reads the connection-string
	// files, which a dry run must not do.
	if n, f := len(cli.SplitList(*azureNamespace)), len(cli.SplitList(*azureConnFile)); f > 0 && n > 1 {
		return fmt.Errorf("-azure-eventhub-namespace lists %d namespaces alongside %d connection strings: a connection string names its own namespace in its Endpoint, so give at most one namespace (as an override) or none", n, f)
	}
	return nil
}

// startAzure starts the Azure diagnostics consumer. It needs no leader election:
// the Kafka consumer group shares the partitions between replicas.
func (p *pipelines) startAzure(ctx context.Context) error {
	if !*azureOn {
		return nil
	}
	sources, err := azurediag.ResolveSources(azurediag.SourceSpec{
		Namespaces:            cli.SplitList(*azureNamespace),
		Topics:                cli.SplitList(*azureTopics),
		Group:                 *azureGroup,
		Start:                 *azureStart,
		ConnectionStringFiles: cli.SplitList(*azureConnFile),
		ClientID:              *azureClientID,
		TenantID:              *azureTenantID,
	}, p.log)
	if err != nil {
		return fmt.Errorf("azure diagnostics: %w", err)
	}
	// Registered only when the pipeline runs, so 0 means "joined and owns
	// nothing", never "off".
	obs.RegisterAzurePartitions(azurediag.AssignedPartitions)
	for _, kafka := range sources {
		reader := azurediag.New(azurediag.Config{
			Kafka:        kafka,
			MetricPrefix: *azurePrefix,
			Chain:        p.logChain(),
			// The ingest attribute pipeline: a pipelines.logs override does not
			// reach these resources (see startEvents).
			Attrs:    p.attrBuilders.Ingest,
			Exporter: p.out,
			Logger:   p.log,
			// A gate per source, so an unreadable hub is named rather than masked
			// by a readable sibling.
			Ready: p.ready.gate(azureGateName(sources, kafka)),
		})
		p.spawn(func() { reader.Run(ctx) })
		p.log.Info("azure diagnostics enabled", "brokers", kafka.Brokers,
			"topics", kafka.Topics, "group", kafka.Group, "start", kafka.Start)
	}
	return nil
}

// azureGateName is the readiness gate for one source: the bare name for a single
// source, which manifests and runbooks refer to, else qualified by the source.
func azureGateName(all []azurediag.KafkaConfig, k azurediag.KafkaConfig) string {
	if len(all) < 2 {
		return gateAzure
	}
	return gateAzure + "[" + k.SourceName() + "]"
}
