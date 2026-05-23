package modal

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"github.com/pelletier/go-toml/v2"
)

type profile struct {
	ServerURL   string `toml:"server_url"`
	TokenID     string `toml:"token_id"`
	TokenSecret string `toml:"token_secret"`
	Environment string `toml:"environment"`
	Active      bool   `toml:"active"`
}

func loadProfile(environment, profileName string) (profile, error) {
	cfg := map[string]profile{}
	configPath, err := modalConfigPath()
	if err != nil {
		return profile{}, err
	}
	content, err := os.ReadFile(configPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return profile{}, fmt.Errorf("reading %s: %w", configPath, err)
	}
	if err == nil {
		if err := toml.Unmarshal(content, &cfg); err != nil {
			return profile{}, fmt.Errorf("parsing %s: %w", configPath, err)
		}
	}
	name := firstNonEmpty(profileName, os.Getenv("MODAL_PROFILE"))
	if name == "" {
		for n, p := range cfg {
			if p.Active {
				name = n
				break
			}
		}
	}
	prof := profile{}
	if name != "" {
		var ok bool
		prof, ok = cfg[name]
		if !ok {
			return profile{}, fmt.Errorf("Modal profile %q not found in %s", name, configPath)
		}
	}
	prof.ServerURL = firstNonEmpty(os.Getenv("MODAL_SERVER_URL"), prof.ServerURL, defaultEndpoint)
	prof.TokenID = firstNonEmpty(os.Getenv("MODAL_TOKEN_ID"), prof.TokenID)
	prof.TokenSecret = firstNonEmpty(os.Getenv("MODAL_TOKEN_SECRET"), prof.TokenSecret)
	prof.Environment = firstNonEmpty(environment, os.Getenv("MODAL_ENVIRONMENT"), prof.Environment)
	if prof.TokenID == "" || prof.TokenSecret == "" {
		return profile{}, fmt.Errorf("missing Modal token_id or token_secret in environment or ~/.modal.toml")
	}
	if _, err := url.Parse(prof.ServerURL); err != nil {
		return profile{}, err
	}
	return prof, nil
}

func modalConfigPath() (string, error) {
	if p := os.Getenv("MODAL_CONFIG_PATH"); p != "" {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".modal.toml"), nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
