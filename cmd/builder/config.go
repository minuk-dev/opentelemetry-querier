package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-viper/mapstructure/v2"
	"gopkg.in/yaml.v3"
)

// errNoModule is returned when the manifest omits dist.module.
var errNoModule = errors.New("builder: manifest dist.module is required")

var errManifest = errors.New("invalid manifest")

// Manifest is the builder.yaml schema.
type Manifest struct {
	Dist struct {
		Name        string `mapstructure:"name"`
		Description string `mapstructure:"description"`
		Module      string `mapstructure:"module"`
		Version     string `mapstructure:"version"`
		CoreVersion string `mapstructure:"core_version"`
		OutputPath  string `mapstructure:"output_path"`
	} `mapstructure:"dist"`
	Acceptors   []Component `mapstructure:"acceptors"`
	Processors  []Component `mapstructure:"processors"`
	Dispatchers []Component `mapstructure:"dispatchers"`
	Connectors  []Component `mapstructure:"connectors"`
	Extensions  []Component `mapstructure:"extensions"`
}

// Component is one selected component, identified by its Go module/import path.
type Component struct {
	GoMod string `mapstructure:"gomod"`
}

func loadManifest(path string) (*Manifest, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", path, err)
	}

	var tree map[string]any

	err = yaml.Unmarshal(raw, &tree)
	if err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", path, err)
	}

	var manifest Manifest

	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		Result:      &manifest,
		ErrorUnused: true,
		TagName:     "mapstructure",
	})
	if err != nil {
		return nil, fmt.Errorf("builder: build decoder: %w", err)
	}

	err = decoder.Decode(tree)
	if err != nil {
		return nil, fmt.Errorf("decode manifest %s: %w", path, err)
	}

	if manifest.Dist.Module == "" {
		return nil, errNoModule
	}

	return &manifest, nil
}
