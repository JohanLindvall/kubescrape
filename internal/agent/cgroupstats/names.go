// SPDX-License-Identifier: MIT

package cgroupstats

// Prometheus-style names, to land beside the cadvisor series they explain.
//
// The CPU names carry no `_seconds`, because the values are a rate in cores. The
// memory gauges leave the unit field EMPTY and state it in the description: some
// OTLP→Prometheus translators would append it to these names, which carry
// `_bytes` in the middle, giving ..._bytes_max_bytes.
//
// The mean is exported although cadvisor gives a CPU average: its memory gauge is one
// instant per scrape, not a mean, and -cadvisor can be off. The sample count tells a
// fresh window from a held one.
const (
	nameCPUStddev  = "container_cpu_usage_stddev"
	nameCPUMax     = "container_cpu_usage_max"
	nameCPUMin     = "container_cpu_usage_min"
	nameCPUMean    = "container_cpu_usage_mean"
	nameCPUSamples = "container_cpu_usage_samples"

	nameMemStddev  = "container_memory_working_set_bytes_stddev"
	nameMemMax     = "container_memory_working_set_bytes_max"
	nameMemMin     = "container_memory_working_set_bytes_min"
	nameMemMean    = "container_memory_working_set_bytes_mean"
	nameMemSamples = "container_memory_working_set_bytes_samples"
)

const (
	// Braces keep a unit from being appended to the name by the OTLP→Prometheus
	// translation.
	unitCores   = "{cpu}"
	unitBytes   = ""
	unitSamples = "{sample}"
)

// Keep the descriptions SHORT. They are repeated on the wire for every container and
// export, and long ones made up most of the payload
// (TestDescriptionsAreAffordablePerContainer).
const (
	descCPUStddev  = "Standard deviation of the container's CPU rate, in cores, per export window."
	descCPUMax     = "Peak CPU rate for the container, in cores, per export window."
	descCPUMin     = "Lowest CPU rate for the container, in cores, per export window."
	descCPUMean    = "Mean CPU rate for the container, in cores, per export window."
	descCPUSamples = "CPU rate readings this window; below 2 the four beside it are the previous window's."

	descMemStddev  = "Standard deviation of the working set (memory.current-inactive_file), in bytes, per export window."
	descMemMax     = "Peak working set (memory.current-inactive_file), in bytes, per export window."
	descMemMin     = "Lowest working set (memory.current-inactive_file), in bytes, per export window."
	descMemMean    = "Mean working set (memory.current-inactive_file), in bytes, per export window."
	descMemSamples = "Working-set readings this window; below 2 the four beside it are the previous window's."
)

// gaugesPerSignal is the length of signalOut.values.
const gaugesPerSignal = 5

type gaugeSpec struct{ name, desc, unit string }

// cpuGauges and memGauges ARE the emitted set, one row per gauge, in
// signalOut.values' order.
var (
	cpuGauges = [gaugesPerSignal]gaugeSpec{
		{nameCPUStddev, descCPUStddev, unitCores},
		{nameCPUMax, descCPUMax, unitCores},
		{nameCPUMin, descCPUMin, unitCores},
		{nameCPUMean, descCPUMean, unitCores},
		{nameCPUSamples, descCPUSamples, unitSamples},
	}
	memGauges = [gaugesPerSignal]gaugeSpec{
		{nameMemStddev, descMemStddev, unitBytes},
		{nameMemMax, descMemMax, unitBytes},
		{nameMemMin, descMemMin, unitBytes},
		{nameMemMean, descMemMean, unitBytes},
		{nameMemSamples, descMemSamples, unitSamples},
	}
)
