// SPDX-License-Identifier: MIT

package docscheck

// JSON Schema generation for the agent's -config YAML, by reflection over the
// structs it decodes into (sigs.k8s.io/yaml, encoding/json, UnmarshalStrict).
//
// The schema must never reject a document the binary accepts:
//
//   - a type with its own UnmarshalJSON renders as an unconstrained schema;
//   - every field is optional, because -check-config validates what is required;
//   - every value below the root also admits null, which is what a YAML key with
//     nothing after it decodes to.
//
// It must also reject what the strict decoder rejects. A recursive type renders
// once into "definitions" and by "$ref" on re-entry; an unconstrained {} there
// would let a typo in a nested section pass the schema and stop every agent.

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strings"
)

// ConfigSchema renders a draft-07 JSON Schema for v's type.
func ConfigSchema(v any, title, description string) ([]byte, error) {
	c := &schemaCtx{
		seen:  map[reflect.Type]bool{},
		names: map[reflect.Type]string{},
		defs:  map[string]any{},
	}
	root := c.schemaFor(reflect.TypeOf(v))
	root["$schema"] = "http://json-schema.org/draft-07/schema#"
	root["title"] = title
	root["description"] = description
	if len(c.defs) > 0 {
		// Draft-07 spells it "definitions"; "$defs" is draft 2019-09.
		root["definitions"] = c.defs
	}
	return json.MarshalIndent(root, "", "  ")
}

var (
	jsonUnmarshaler = reflect.TypeFor[json.Unmarshaler]()
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// schemaCtx carries the walk's state: seen is the ancestor path, names and defs
// the registry of recursive types.
type schemaCtx struct {
	seen  map[reflect.Type]bool
	names map[reflect.Type]string
	defs  map[string]any
}

func (c *schemaCtx) schemaFor(t reflect.Type) map[string]any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if c.seen[t] {
		// A cycle. Only a struct can be on the path, so define always has fields.
		return c.define(t)
	}
	if t.Implements(jsonUnmarshaler) || reflect.PointerTo(t).Implements(jsonUnmarshaler) {
		return map[string]any{}
	}
	// After json.Unmarshaler, which takes precedence in encoding/json too. A
	// TextUnmarshaler accepts only a JSON string (or null).
	if t.Implements(textUnmarshaler) || reflect.PointerTo(t).Implements(textUnmarshaler) {
		return map[string]any{"type": "string"}
	}
	switch t.Kind() {
	case reflect.Struct:
		c.seen[t] = true
		defer delete(c.seen, t)
		return c.structSchema(t)
	case reflect.Map:
		return map[string]any{
			"type":                 "object",
			"additionalProperties": nullable(c.schemaFor(t.Elem())),
		}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": "string"} // []byte: base64 text
		}
		return map[string]any{"type": "array", "items": nullable(c.schemaFor(t.Elem()))}
	case reflect.String:
		return map[string]any{"type": "string"}
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}
	default:
		return map[string]any{} // interface{} and anything exotic: any
	}
}

// structSchema renders t's fields as an object schema. The caller has already
// put t on the ancestor path.
func (c *schemaCtx) structSchema(t reflect.Type) map[string]any {
	props := map[string]any{}
	c.collectStructProps(t, props)
	return map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false, // UnmarshalStrict's behavior
	}
}

// define registers t under definitions (once) and returns a $ref to it. The name
// must be reserved before the body is built, or a recursive type never terminates.
func (c *schemaCtx) define(t reflect.Type) map[string]any {
	name, ok := c.names[t]
	if !ok {
		name = defName(t)
		for other, taken := range c.names {
			if taken == name && other != t {
				// Two identically named types from different packages: a merge would
				// describe one with the other's fields.
				name = t.PkgPath() + "." + t.Name()
				break
			}
		}
		c.names[t] = name
		c.defs[name] = nil // reserve first: the render below re-enters t
		outer := c.seen
		c.seen = map[reflect.Type]bool{t: true}
		c.defs[name] = c.structSchema(t)
		c.seen = outer
	}
	return map[string]any{"$ref": "#/definitions/" + jsonPointerEscape(name)}
}

// defName is the definition key for t: "pkg.Type", the same string Go prints.
func defName(t reflect.Type) string {
	if t.Name() == "" {
		return "anonymous" // unreachable for a named config type; kept total
	}
	return t.String()
}

// jsonPointerEscape escapes a JSON-pointer token (RFC 6901): a package path in a
// definition name can contain "/".
func jsonPointerEscape(s string) string {
	s = strings.ReplaceAll(s, "~", "~0")
	return strings.ReplaceAll(s, "/", "~1")
}

// collectStructProps flattens a struct's exported fields into props, descending
// into untagged embedded structs as encoding/json does.
//
// The embedded arm runs before the exported check, because encoding/json also
// promotes the fields of an unexported embedded struct. It cannot allocate a
// pointer to one, so those keys stay out.
func (c *schemaCtx) collectStructProps(t reflect.Type, props map[string]any) {
	for f := range t.Fields() {
		tag, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if tag == "-" {
			continue
		}
		if f.Anonymous && tag == "" {
			ft, ptr := f.Type, false
			for ft.Kind() == reflect.Pointer {
				ft, ptr = ft.Elem(), true
			}
			if ft.Kind() == reflect.Struct && (f.IsExported() || !ptr) {
				c.collectStructProps(ft, props)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if tag == "" {
			tag = f.Name
		}
		props[tag] = nullable(c.schemaFor(f.Type))
	}
}

// nullable adds the null arm: a second type on a typed schema, an anyOf around a
// $ref (draft-07 ignores keywords beside one), and nothing on a schema without a
// type, which already accepts null.
func nullable(s map[string]any) map[string]any {
	if ref, ok := s["$ref"]; ok {
		return map[string]any{"anyOf": []any{map[string]any{"$ref": ref}, map[string]any{"type": "null"}}}
	}
	if t, ok := s["type"].(string); ok {
		s["type"] = []any{t, "null"}
	}
	return s
}
