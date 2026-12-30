package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/jmarceno/duck-mem/internal/ingest"
)

// excludedHarnesses returns the harnesses the user turned off. An unreadable
// config is an error, not an empty list: collecting a harness the user
// excluded cannot be taken back quietly.
func excludedHarnesses() ([]string, error) {
	c, err := readConfig()
	return c.ExcludedHarnesses, err
}

// parseHarnesses reads a comma-separated list of harness names, or "all".
func parseHarnesses(list string) ([]string, error) {
	var known, out []string
	for _, h := range ingest.Harnesses {
		known = append(known, h.Name)
	}
	for _, name := range strings.Split(list, ",") {
		name = strings.ToLower(strings.TrimSpace(name))
		switch {
		case name == "":
		case name == "all":
			out = append(out, known...)
		case slices.Contains(known, name):
			out = append(out, name)
		default:
			return nil, fmt.Errorf("unknown harness %q; supported: %s", name, strings.Join(known, ", "))
		}
	}
	return out, nil
}

// filterHarnesses turns collection off for exclude and back on for include.
// It only changes what later syncs read; stored history is never touched.
func filterHarnesses(exclude, include []string) error {
	for _, name := range exclude {
		if slices.Contains(include, name) {
			return fmt.Errorf("%s is both excluded and included", name)
		}
	}
	return updateConfig(func(c *config) {
		all := append(c.ExcludedHarnesses, exclude...)
		slices.Sort(all)
		c.ExcludedHarnesses = slices.DeleteFunc(slices.Compact(all), func(name string) bool {
			return slices.Contains(include, name)
		})
	})
}

// toggleHarness flips one harness, for a click on its menu checkbox.
func toggleHarness(name string) error {
	return updateConfig(func(c *config) {
		if i := slices.Index(c.ExcludedHarnesses, name); i >= 0 {
			c.ExcludedHarnesses = slices.Delete(c.ExcludedHarnesses, i, i+1)
			return
		}
		c.ExcludedHarnesses = append(c.ExcludedHarnesses, name)
	})
}

func filterCmd(args []string) {
	fs := flag.NewFlagSet("filter", flag.ExitOnError)
	excludeList := fs.String("exclude", "", "harnesses to stop collecting (comma-separated, or all)")
	includeList := fs.String("include", "", "harnesses to collect again (comma-separated, or all)")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "usage: duck-mem filter [--exclude LIST] [--include LIST]")
		os.Exit(2)
	}
	exclude, err := parseHarnesses(*excludeList)
	if err != nil {
		fatal(err)
	}
	include, err := parseHarnesses(*includeList)
	if err != nil {
		fatal(err)
	}
	if len(exclude)+len(include) > 0 {
		if err := filterHarnesses(exclude, include); err != nil {
			fatal(err)
		}
	}
	excluded, err := excludedHarnesses()
	if err != nil {
		fatal(err)
	}
	for _, h := range ingest.Harnesses {
		mark := "x"
		if slices.Contains(excluded, h.Name) {
			mark = " "
		}
		fmt.Printf("[%s] %-12s %s\n", mark, h.Name, h.Label)
	}
}
