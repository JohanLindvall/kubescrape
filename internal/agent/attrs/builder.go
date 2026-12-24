// SPDX-License-Identifier: MIT

package attrs

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"text/template"
	"text/template/parse"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/regexcost"
)

// templateWarnEvery paces the render-failure line per template. Build runs per
// resource, thousands of times per scrape cycle.
const templateWarnEvery = 5 * time.Minute

// NodeInfo is the metadata of the node the agent runs on.
type NodeInfo struct {
	Name        string
	Labels      map[string]string
	Annotations map[string]string
}

// Context carries the metadata available when one resource is built. Fields
// are nil/empty when not applicable (e.g. no Container on a pod-level
// resource).
type Context struct {
	Node      *NodeInfo
	Pod       *kubemeta.Pod
	Container *kubemeta.Container
	Service   *kubemeta.Service
}

// Pipeline names accepted under Config.Pipelines. "self" is the agent's own metrics,
// whose Pod is the one the agent runs in.
//
// "summary" governs only the node-level resource of the kubelet's /stats/summary.
// Its pod, container and volume resources use the cadvisor pipeline, because the
// two series join only while their resources are identical.
//
// "ingest" also covers the Kubernetes events and Azure diagnostics readers, so a
// "logs" override does not reach the events about a pod.
var pipelineNames = []string{"logs", "targets", "cadvisor", "node", "summary", "journal", "ingest", "self"}

// Config declares how resource attributes are built. It is the
// `resourceAttributes` section of the agent config:
//
//	defaults: true            # include the built-in k8s.* mapping
//	static:                   # fixed attributes on every resource
//	  cluster: prod-eu
//	attributes:               # Go templates evaluated against Context
//	  team: '{{ index .Pod.Labels "team" }}'
//	  service.name: '{{ coalesce (index .Pod.Labels "gp/service-name") (index .Pod.Labels "app.kubernetes.io/name") .Pod.Name }}'
//	  k8s.node.zone: '{{ with .Node }}{{ index .Labels "topology.kubernetes.io/zone" }}{{ end }}'
//	pipelines:                # per-pipeline overrides (logs|targets|cadvisor|node|summary|journal|ingest|self)
//	  node:
//	    attributes:
//	      service.name: aks-node
//
// Template attributes that evaluate to "" (or fail, e.g. a nil .Pod) are
// omitted. Available functions besides the text/template built-ins:
// env, coalesce (first non-empty), default, regexMatch, regexReplace.
type Config struct {
	// Defaults includes the built-in mapping (k8s.pod.name, owners, labels,
	// ...); absent means true.
	Defaults *bool `json:"defaults,omitempty"`
	// Static attributes are set verbatim on every resource.
	Static map[string]string `json:"static,omitempty"`
	// Attributes maps attribute keys to Go templates over Context.
	Attributes map[string]string `json:"attributes,omitempty"`
	// InstancePrefix is prepended to the derived service.instance.id (see
	// PrefixInstance). It defaults per pipeline (defaultInstancePrefix); set it to
	// "" to disable.
	InstancePrefix *string `json:"instancePrefix,omitempty"`
	// Enable keeps only resource attributes whose key matches one of these
	// anchored regexes (empty keeps all); Disable drops matching keys. Both are
	// applied last, after defaults, static values and templates. Top level only:
	// every pipeline shares the filter.
	Enable  []string `json:"enable,omitempty"`
	Disable []string `json:"disable,omitempty"`
	// Pipelines overrides/extends the top-level settings for one pipeline;
	// static and attribute maps merge with the pipeline entry winning.
	Pipelines map[string]*Config `json:"pipelines,omitempty"`
}

// defaultInstancePrefix is the built-in service.instance.id prefix per pipeline,
// unless the config sets InstancePrefix. "summary" needs one because its node
// resource has the same service.name and node name as the kubelet's /metrics
// scrape, and would share its (job, instance).
var defaultInstancePrefix = map[string]string{"cadvisor": "cadvisor", "summary": "summary"}

// validatePipelines rejects unknown pipeline names, which strict YAML parsing cannot
// catch in map keys, and nested pipeline sections.
func (c *Config) validatePipelines() error {
	if c == nil {
		return nil
	}
	for name, sub := range c.Pipelines {
		if !slices.Contains(pipelineNames, name) {
			return fmt.Errorf("unknown pipeline %q (want one of %s)", name, strings.Join(pipelineNames, ", "))
		}
		if sub != nil && len(sub.Pipelines) > 0 {
			return fmt.Errorf("pipeline %q must not nest pipelines", name)
		}
		if sub != nil && (len(sub.Enable) > 0 || len(sub.Disable) > 0) {
			return fmt.Errorf("pipeline %q must not set enable/disable: the attribute filter is global — set them at the top level of resourceAttributes", name)
		}
	}
	return nil
}

// Builders holds one compiled Builder per pipeline. A nil *Builders (or nil
// field) means built-in defaults.
type Builders struct {
	Logs     *Builder
	Targets  *Builder
	Cadvisor *Builder
	Node     *Builder
	Summary  *Builder
	Journal  *Builder
	Ingest   *Builder
	Self     *Builder
}

// NewBuilders compiles one builder per pipeline from cfg (nil = defaults
// everywhere), all sharing one filter.
func NewBuilders(cfg *Config, filter *Filter) (*Builders, error) {
	if err := cfg.validatePipelines(); err != nil {
		return nil, err
	}
	b := &Builders{}
	assign := map[string]**Builder{
		"logs": &b.Logs, "targets": &b.Targets, "cadvisor": &b.Cadvisor,
		"node": &b.Node, "summary": &b.Summary, "journal": &b.Journal,
		"ingest": &b.Ingest, "self": &b.Self,
	}
	for _, name := range pipelineNames {
		var sub *Config
		if cfg != nil {
			sub = cfg.Pipelines[name]
		}
		merged := mergeConfig(cfg, sub)
		// An explicit pipeline section wins, then the built-in default, then the
		// top-level value, so that a global prefix cannot remove cadvisor's
		// collision protection.
		//
		// Kube-state-metrics split resources get both: the splitter adds its own
		// prefix after Build has applied this one.
		if sub == nil || sub.InstancePrefix == nil {
			if p, ok := defaultInstancePrefix[name]; ok {
				merged.InstancePrefix = &p
			}
		}
		pb, err := NewBuilder(merged, filter)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q: %w", name, err)
		}
		*assign[name] = pb
	}
	return b, nil
}

// mergeConfig overlays a pipeline config onto the base (nil base allowed); maps
// merge with the pipeline winning.
func mergeConfig(base, over *Config) *Config {
	out := &Config{}
	if base != nil {
		out.Defaults = base.Defaults
		out.InstancePrefix = base.InstancePrefix
	}
	if over != nil {
		if over.Defaults != nil {
			out.Defaults = over.Defaults
		}
		if over.InstancePrefix != nil {
			out.InstancePrefix = over.InstancePrefix
		}
	}
	out.Static = mergeMaps(overMap(base, func(c *Config) map[string]string { return c.Static }),
		overMap(over, func(c *Config) map[string]string { return c.Static }))
	out.Attributes = mergeMaps(overMap(base, func(c *Config) map[string]string { return c.Attributes }),
		overMap(over, func(c *Config) map[string]string { return c.Attributes }))
	return out
}

func overMap(c *Config, get func(*Config) map[string]string) map[string]string {
	if c == nil {
		return nil
	}
	return get(c)
}

func mergeMaps(base, over map[string]string) map[string]string {
	if len(base) == 0 && len(over) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(over))
	maps.Copy(out, base)
	maps.Copy(out, over)
	return out
}

// Builder produces the resource attributes for every exported resource: the
// built-in mapping (unless disabled), static attributes, template attributes, and
// finally the enable/disable filter.
type Builder struct {
	defaults       bool
	static         map[string]string
	dynamic        []dynamicAttr
	instancePrefix string
	filter         *Filter
}

type dynamicAttr struct {
	key  string
	tmpl *template.Template
	// warn throttles the line explaining why this attribute is missing. A
	// pointer because a Throttle must not be copied after first use.
	warn *logdedupe.Throttle
}

// regexCache backs the template regex functions. A template can compose a pattern
// from per-object data, so what the cache holds is bounded:
//
//   - maxRegexKeys bounds the count, by evicting (see genCache);
//   - maxRegexInsts bounds one program. A few KB of repeats can expand to tens of
//     MB, so a larger one is refused before it is compiled;
//   - maxRegexWeight bounds the total, to about two generations of it.
const (
	maxRegexKeys = 1024
	// Far above any pattern a template plausibly needs; about 400 KB retained.
	maxRegexInsts = 1 << 13
	// About 6 MB of compiled programs per generation.
	maxRegexWeight = 1 << 17
	// regexInstBytes is what one instruction costs (regexp/syntax's instSize),
	// used to charge the pattern string a cache entry also holds.
	regexInstBytes = 40
)

// regexEntry is one cached pattern: the compiled program or the error, and its
// weight against maxRegexWeight.
type regexEntry struct {
	re     *regexp.Regexp
	err    error
	weight int
}

var regexCache = newWeightedGenCache(maxRegexKeys, maxRegexWeight, func(e regexEntry) int { return e.weight })

func cachedRegexp(pattern string) (*regexp.Regexp, error) {
	if e, ok := regexCache.load(pattern); ok {
		return e.re, e.err
	}
	key, e := compileBounded(pattern)
	regexCache.store(key, e)
	return e.re, e.err
}

// compileBounded compiles pattern unless parsing it would take too long or its
// program would exceed maxRegexInsts; both are refused as syntax.ErrLarge. The key
// returned is the copy of the pattern that the program retains, so the entry holds
// the text once.
func compileBounded(pattern string) (string, regexEntry) {
	e := regexEntry{weight: 1 + len(pattern)/regexInstBytes}
	parsed, err := regexcost.Parse(pattern)
	if err != nil {
		e.err = err
		return pattern, e
	}
	insts := regexcost.Insts(parsed, maxRegexInsts)
	if insts > maxRegexInsts {
		e.err = &syntax.Error{Code: syntax.ErrLarge, Expr: pattern}
		return pattern, e
	}
	re, key, err := regexcost.Compile(pattern, parsed)
	if err != nil {
		e.err = err
		return pattern, e
	}
	e.re = re
	e.weight += insts
	return key, e
}

// templateFuncs are available in attribute templates.
var templateFuncs = template.FuncMap{
	"env": os.Getenv,
	"coalesce": func(vals ...string) string {
		for _, v := range vals {
			if v != "" {
				return v
			}
		}
		return ""
	},
	"default": func(def, s string) string {
		if s == "" {
			return def
		}
		return s
	},
	"regexMatch": func(pattern, s string) (bool, error) {
		re, err := cachedRegexp(pattern)
		if err != nil {
			return false, err
		}
		return re.MatchString(s), nil
	},
	"regexReplace": func(pattern, replacement, s string) (string, error) {
		re, err := cachedRegexp(pattern)
		if err != nil {
			return "", err
		}
		return re.ReplaceAllString(s, replacement), nil
	},
}

// NewBuilder compiles a Builder; a nil cfg means defaults only. Pipeline sections of
// cfg are ignored here (see NewBuilders). Templates are also checked
// (validateTemplate), so -check-config sees their config errors.
func NewBuilder(cfg *Config, filter *Filter) (*Builder, error) {
	b := &Builder{defaults: true, filter: filter}
	if cfg == nil {
		return b, nil
	}
	if cfg.Defaults != nil {
		b.defaults = *cfg.Defaults
	}
	if cfg.InstancePrefix != nil {
		b.instancePrefix = *cfg.InstancePrefix
	}
	b.static = cfg.Static

	keys := make([]string, 0, len(cfg.Attributes))
	for key := range cfg.Attributes {
		keys = append(keys, key)
	}
	slices.Sort(keys) // deterministic evaluation order
	for _, key := range keys {
		tmpl, err := template.New(key).Funcs(templateFuncs).Option("missingkey=zero").Parse(cfg.Attributes[key])
		if err != nil {
			return nil, fmt.Errorf("attribute %q: %w", key, err)
		}
		if err := validateTemplate(tmpl); err != nil {
			return nil, fmt.Errorf("attribute %q: %w", key, err)
		}
		b.dynamic = append(b.dynamic, dynamicAttr{key: key, tmpl: tmpl, warn: &logdedupe.Throttle{}})
	}
	return b, nil
}

// validateTemplate returns the errors in tmpl that no Context could avoid: a bad
// literal regex, in any branch, and an unknown field that a dry run reaches. Build
// skips failing templates, so only this reports them.
func validateTemplate(tmpl *template.Template) error {
	for _, t := range tmpl.Templates() {
		if t.Tree == nil {
			continue
		}
		if err := validatePatterns(t.Tree, t.Root); err != nil {
			return err
		}
	}
	// Every pointer is set, so any field a template names is resolved against the
	// real types.
	err := tmpl.Execute(io.Discard, Context{
		Node:      &NodeInfo{},
		Pod:       &kubemeta.Pod{NamespaceMetadata: &kubemeta.ObjectMeta{}},
		Container: &kubemeta.Container{},
		Service:   &kubemeta.Service{},
	})
	// Any other error may depend on the values: {{ (index .Pod.Owners 0).Name }}
	// fails here and works on every owned pod. text/template has no typed error for
	// an unknown field, so match its message (pinned by TestTemplateValidation).
	if err != nil && strings.Contains(err.Error(), "can't evaluate field") {
		return err
	}
	return nil
}

// validatePatterns compiles the pattern of every regex call under n that does not
// depend on the Context. A pattern held in a variable counts as dependent.
func validatePatterns(tree *parse.Tree, n parse.Node) error {
	if cmd, ok := n.(*parse.CommandNode); ok && len(cmd.Args) > 1 {
		fn, ok := cmd.Args[0].(*parse.IdentifierNode)
		if ok && (fn.Ident == "regexMatch" || fn.Ident == "regexReplace") && !readsData(cmd.Args[1]) {
			if pattern, ok := renderConstant(cmd.Args[1]); ok {
				if _, err := cachedRegexp(pattern); err != nil {
					location, _ := tree.ErrorContext(cmd)
					return fmt.Errorf("template: %s: %s: %w", location, fn.Ident, err)
				}
			}
		}
	}
	for _, child := range templateChildren(n) {
		if err := validatePatterns(tree, child); err != nil {
			return err
		}
	}
	return nil
}

// readsData reports whether n refers to the Context, directly or through a variable.
func readsData(n parse.Node) bool {
	switch n.(type) {
	case *parse.DotNode, *parse.FieldNode, *parse.VariableNode:
		return true
	}
	return slices.ContainsFunc(templateChildren(n), readsData)
}

// renderConstant evaluates an argument that does not read data. It fails for one
// that is an error in itself, which is not the pattern's fault.
func renderConstant(arg parse.Node) (string, bool) {
	tmpl, err := template.New("").Funcs(templateFuncs).Parse("{{ " + arg.String() + " }}")
	if err != nil {
		return "", false
	}
	var sb strings.Builder
	err = tmpl.Execute(&sb, nil)
	return sb.String(), err == nil
}

// templateChildren returns the nodes directly under n, or nil for a leaf.
func templateChildren(n parse.Node) []parse.Node {
	switch n := n.(type) {
	case *parse.ListNode:
		if n != nil { // an absent else
			return n.Nodes
		}
	case *parse.ActionNode:
		return []parse.Node{n.Pipe}
	case *parse.IfNode:
		return []parse.Node{n.Pipe, n.List, n.ElseList}
	case *parse.RangeNode:
		return []parse.Node{n.Pipe, n.List, n.ElseList}
	case *parse.WithNode:
		return []parse.Node{n.Pipe, n.List, n.ElseList}
	case *parse.TemplateNode:
		return []parse.Node{n.Pipe}
	case *parse.PipeNode:
		if n != nil { // {{ template "x" }} passes no data
			children := make([]parse.Node, len(n.Cmds))
			for i, cmd := range n.Cmds {
				children[i] = cmd
			}
			return children
		}
	case *parse.CommandNode:
		return n.Args
	case *parse.ChainNode:
		return []parse.Node{n.Node}
	}
	return nil
}

// Build fills res from ctx. A nil receiver means defaults only, no filter.
func (b *Builder) Build(res pcommon.Resource, ctx Context) {
	// Size the attribute slice once: growing it was half the bytes this call
	// allocated.
	res.Attributes().EnsureCapacity(res.Attributes().Len() + b.attrCount(ctx))
	if b == nil || b.defaults {
		if ctx.Node != nil && ctx.Node.Name != "" {
			res.Attributes().PutStr("k8s.node.name", ctx.Node.Name)
		}
		if ctx.Pod != nil {
			Pod(res, *ctx.Pod)
		}
		if ctx.Container != nil {
			Container(res, *ctx.Container)
		}
		if ctx.Service != nil {
			Service(res, ctx.Service)
		}
	}
	if b != nil {
		for key, value := range b.static {
			res.Attributes().PutStr(key, value)
		}
		var sb strings.Builder
		for i := range b.dynamic {
			d := &b.dynamic[i]
			sb.Reset()
			// An error or an empty result means the attribute does not apply here.
			// Config errors were refused at construction (validateTemplate), and an
			// error is legitimate for a pipeline whose Context lacks the field, so
			// it is only Debug.
			if err := d.tmpl.Execute(&sb, ctx); err != nil {
				if slog.Default().Enabled(context.Background(), slog.LevelDebug) && d.warn.Allow(templateWarnEvery) {
					slog.Debug("a resourceAttributes template failed to render, so the attribute is omitted "+
						"from this resource", "key", d.key, "error", err)
				}
				continue
			}
			if sb.Len() > 0 {
				res.Attributes().PutStr(d.key, sb.String())
			}
		}
	}
	// After the static and template attributes, which may set the identity it
	// derives from.
	Identity(res)
	if b == nil {
		return
	}
	PrefixInstance(res, b.instancePrefix)
	b.filter.Apply(res)
}

// attrCount is an upper bound on the attributes Build is about to put, for
// pre-sizing only.
func (b *Builder) attrCount(ctx Context) int {
	n := 2 // Identity: service.namespace + service.instance.id
	if b == nil || b.defaults {
		if ctx.Node != nil {
			n++ // k8s.node.name
		}
		if p := ctx.Pod; p != nil {
			// namespace, name, uid, node, ip, service.name.
			n += 6 + len(p.Owners) + len(p.Labels)
			if p.NamespaceMetadata != nil {
				n += len(p.NamespaceMetadata.Labels)
			}
		}
		if ctx.Container != nil {
			n += 4 // name, id, image, restart_count
		}
		if ctx.Service != nil {
			n += 2 // name, uid
		}
	}
	if b != nil {
		n += len(b.static) + len(b.dynamic)
	}
	return n
}

// FilterResource applies the builder's global attribute filter to an already-built
// resource, for callers that stamp attributes after Build: the operator's
// enable/disable lists must have the last word. Nil-safe.
func (b *Builder) FilterResource(res pcommon.Resource) {
	if b == nil {
		return
	}
	b.filter.Apply(res)
}
