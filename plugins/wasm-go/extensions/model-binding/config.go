package main

import (
	"fmt"
	"strings"

	"github.com/tidwall/gjson"
)

// maxNameLength bounds consumer names and targets. Both end up in a request
// header; key-auth consumer names are far shorter in practice.
const maxNameLength = 256

// Config is one parsed configuration: a rule (one name route) or the global
// config. An empty bindings table is valid and makes the plugin a no-op; the
// gateway ships that as the global config so the plugin always loads.
type Config struct {
	// bindings maps a consumer name, as key-auth writes it into
	// X-Mse-Consumer, to the target route key put into targetHeader.
	bindings map[string]string
	metrics  *pluginMetrics
}

func parseConfig(json gjson.Result, config *Config) error {
	if !json.IsObject() {
		return fmt.Errorf("config must be an object")
	}
	// Keys starting with "_" belong to the wrapper (rules, match conditions).
	var unknown string
	json.ForEach(func(key, _ gjson.Result) bool {
		if name := key.String(); name != "bindings" && !strings.HasPrefix(name, "_") {
			unknown = name
			return false
		}
		return true
	})
	if unknown != "" {
		return fmt.Errorf("unknown field %q", unknown)
	}
	table := json.Get("bindings")
	if !table.Exists() {
		return fmt.Errorf(`bindings is required; use {"bindings": {}} for a config that binds nothing`)
	}
	if !table.IsObject() {
		return fmt.Errorf("bindings must be an object of consumer name to target")
	}
	config.bindings = map[string]string{}
	var err error
	table.ForEach(func(key, value gjson.Result) bool {
		consumer := key.String()
		switch {
		case !validToken(consumer):
			err = fmt.Errorf("bindings: consumer name %q must be 1..%d printable characters without spaces", consumer, maxNameLength)
		case value.Type != gjson.String || !validToken(value.String()):
			err = fmt.Errorf("bindings[%q]: target must be a string of 1..%d printable characters without spaces", consumer, maxNameLength)
		default:
			if _, dup := config.bindings[consumer]; dup {
				// A JSON object may repeat a key; gjson would keep both. A
				// repeated consumer is a rendering bug, not a choice.
				err = fmt.Errorf("bindings: consumer %q appears more than once", consumer)
			} else {
				config.bindings[consumer] = value.String()
			}
		}
		return err == nil
	})
	if err != nil {
		return err
	}
	config.metrics = newPluginMetrics()
	return nil
}

// validToken accepts what can go into a header value unchanged: visible ASCII,
// no spaces, bounded length.
func validToken(s string) bool {
	if s == "" || len(s) > maxNameLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}
