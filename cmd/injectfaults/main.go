// patches a Byzantine fault profile into an existing node config.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	configPath := flag.String("config", "", "path to node config JSON to patch")
	profilePath := flag.String("profile", "", "path to fault profile JSON to inject")
	flag.Parse()

	if *configPath == "" || *profilePath == "" {
		fmt.Fprintln(os.Stderr, "usage: injectfaults -config <config.json> -profile <profile.json>")
		os.Exit(1)
	}

	configData, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("read config: %v", err)
	}
	profileData, err := os.ReadFile(*profilePath)
	if err != nil {
		log.Fatalf("read profile: %v", err)
	}

	// decode config as a generic map to preserve unknown fields
	var cfg map[string]any
	if err := json.Unmarshal(configData, &cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}
	var profile any
	if err := json.Unmarshal(profileData, &profile); err != nil {
		log.Fatalf("parse profile: %v", err)
	}

	cfg["faults"] = profile

	out, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		log.Fatalf("marshal patched config: %v", err)
	}
	if err := os.WriteFile(*configPath, out, 0644); err != nil {
		log.Fatalf("write config: %v", err)
	}

	fmt.Printf("injected fault profile from %s into %s\n", *profilePath, *configPath)
}
