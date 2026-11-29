package outrunner

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the outrunner configuration file format.
type Config struct {
	URL       string `yaml:"url"`
	TokenFile string `yaml:"token_file"`
	// MemoryBudget, in MiB, bounds the reservations of all running runners
	// together; 0 means no shared limit.
	MemoryBudget int `yaml:"memory_budget,omitempty"`
	// MemoryFloor, in MiB, of the host's MemAvailable is kept free when
	// admitting a runner; 0 admits on the budget alone.
	MemoryFloor int `yaml:"memory_floor,omitempty"`
	// MemoryAging is how long a waiting runner may be overtaken by smaller
	// ones before it takes the next freed memory; 0 means never.
	MemoryAging time.Duration           `yaml:"memory_aging,omitempty"`
	Runners     map[string]RunnerConfig `yaml:"runners"`
}

// RunnerConfig defines a runner environment and the scale set it registers.
// The map key in Config.Runners is used as the scale set name.
// Exactly one of Docker, Libvirt, or Tart must be set.
// URL and TokenFile are optional per-runner overrides; when empty the global
// Config values are used.
type RunnerConfig struct {
	URL        string   `yaml:"url,omitempty"`
	TokenFile  string   `yaml:"token_file,omitempty"`
	Labels     []string `yaml:"labels"`
	MaxRunners int      `yaml:"max_runners,omitempty"`
	// MemoryReservation, in MiB, is what the memory budget counts for each
	// runner when it differs from the environment's memory limit, for example
	// to include the service containers its jobs start.
	MemoryReservation int           `yaml:"memory_reservation,omitempty"`
	Docker            *DockerImage  `yaml:"docker,omitempty"`
	Libvirt           *LibvirtImage `yaml:"libvirt,omitempty"`
	Tart              *TartImage    `yaml:"tart,omitempty"`
}

// DockerMount defines a bind mount for a Docker container.
type DockerMount struct {
	Source   string `yaml:"source"`
	Target   string `yaml:"target"`
	ReadOnly bool   `yaml:"read_only"`
}

// TartMount defines a shared directory for a Tart VM.
// Name is passed as the --dir label; it becomes the subdirectory name
// under the mount point inside the guest.
type TartMount struct {
	Name     string `yaml:"name"`
	Source   string `yaml:"source"`
	ReadOnly bool   `yaml:"read_only"`
}

// LibvirtMount defines a virtiofs host directory share for a libvirt VM.
// The directory is exposed via virtiofs; the tag is derived from the source basename.
// On Windows guests, VirtioFsSvc mounts it automatically as a drive letter.
type LibvirtMount struct {
	Source string `yaml:"source"`
}

// LibvirtFirmware selects the UEFI firmware instead of libvirt autoselection,
// which prefers Secure Boot builds. Each VM gets its own copy of the variables
// template, stored beside its overlay.
type LibvirtFirmware struct {
	Path     string `yaml:"path"`
	VarsPath string `yaml:"vars_path"`
}

// DockerImage configures a Docker-based runner.
type DockerImage struct {
	// Host is this runner's Docker or Podman API endpoint, such as
	// unix:///run/podman/podman.sock. Empty uses DOCKER_HOST, then the docker
	// CLI's active context, as every runner without one does.
	Host      string        `yaml:"host,omitempty"`
	Image     string        `yaml:"image"`
	RunnerCmd string        `yaml:"runner_cmd"`
	Network   string        `yaml:"network,omitempty"` // container network mode, e.g. "host"; default is the runtime's
	Userns    string        `yaml:"userns,omitempty"`  // user namespace mode, e.g. "keep-id:uid=1001,gid=1001"
	MemoryMB  int           `yaml:"memory,omitempty"`  // memory limit in MiB; 0 means no limit
	Devices   []string      `yaml:"devices,omitempty"` // host device paths, mapped to the same path read-write
	GroupAdd  []string      `yaml:"group_add,omitempty"`
	Mounts    []DockerMount `yaml:"mounts"`
}

// LibvirtImage configures a libvirt/QEMU-based runner.
type LibvirtImage struct {
	Path      string           `yaml:"path"`
	RunnerCmd string           `yaml:"runner_cmd"`
	Socket    string           `yaml:"socket"`
	CPUs      int              `yaml:"cpus"`
	MemoryMB  int              `yaml:"memory"`
	Mount     *LibvirtMount    `yaml:"mount"`
	Firmware  *LibvirtFirmware `yaml:"firmware"`
	TPM       bool             `yaml:"tpm"`
}

// TartImage configures a Tart-based runner (macOS/Linux on Apple Silicon).
type TartImage struct {
	Image     string      `yaml:"image"` // OCI image or local VM name
	RunnerCmd string      `yaml:"runner_cmd"`
	CPUs      int         `yaml:"cpus"`
	MemoryMB  int         `yaml:"memory"`
	Mounts    []TartMount `yaml:"mounts"`
}

// ProviderType returns which provisioner backend this runner uses.
func (r *RunnerConfig) ProviderType() string {
	switch {
	case r.Docker != nil:
		return "docker"
	case r.Libvirt != nil:
		return "libvirt"
	case r.Tart != nil:
		return "tart"
	default:
		return ""
	}
}

// LoadConfig reads and parses a config file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	if len(cfg.Runners) == 0 {
		return nil, fmt.Errorf("no runners configured (uncomment the runners section in %s)", path)
	}

	for name, runner := range cfg.Runners {
		if len(runner.Labels) == 0 {
			return nil, fmt.Errorf("runner %q: labels are required", name)
		}
		if runner.ProviderType() == "" {
			return nil, fmt.Errorf("runner %q: must specify docker, libvirt, or tart", name)
		}

		if runner.Libvirt != nil && runner.Libvirt.Firmware != nil {
			if fw := runner.Libvirt.Firmware; fw.Path == "" || fw.VarsPath == "" {
				return nil, fmt.Errorf("runner %q: libvirt firmware requires path and vars_path", name)
			}
		}
		if runner.Docker != nil && runner.Docker.MemoryMB < 0 {
			return nil, fmt.Errorf("runner %q: docker memory must not be negative", name)
		}
		if runner.Docker != nil && runner.Docker.Host != "" && !strings.Contains(runner.Docker.Host, "://") {
			return nil, fmt.Errorf("runner %q: docker host %q must be a URL such as unix:///path/to/socket", name, runner.Docker.Host)
		}
		if runner.Docker != nil {
			for _, dev := range runner.Docker.Devices {
				if !filepath.IsAbs(dev) {
					return nil, fmt.Errorf("runner %q: docker device %q must be an absolute path", name, dev)
				}
			}
		}

		// Apply defaults for libvirt runners
		if runner.Libvirt != nil {
			if runner.Libvirt.CPUs == 0 {
				runner.Libvirt.CPUs = 4
			}
			if runner.Libvirt.MemoryMB == 0 {
				runner.Libvirt.MemoryMB = 8192
			}
		}

		// Apply defaults for tart runners
		if runner.Tart != nil {
			if runner.Tart.CPUs == 0 {
				runner.Tart.CPUs = 4
			}
			if runner.Tart.MemoryMB == 0 {
				runner.Tart.MemoryMB = 8192
			}
		}

		if runner.MemoryReservation < 0 {
			return nil, fmt.Errorf("runner %q: memory_reservation must not be negative", name)
		}
		if cfg.MemoryBudget > 0 && (runner.ReservationMB() <= 0 || runner.ReservationMB() > cfg.MemoryBudget) {
			return nil, fmt.Errorf("runner %q: memory_budget needs a memory limit or memory_reservation between 1 and %d MiB", name, cfg.MemoryBudget)
		}

		cfg.Runners[name] = runner
	}
	if cfg.MemoryBudget < 0 || cfg.MemoryFloor < 0 || cfg.MemoryAging < 0 {
		return nil, fmt.Errorf("memory_budget, memory_floor and memory_aging must not be negative")
	}
	if cfg.MemoryBudget == 0 && (cfg.MemoryFloor > 0 || cfg.MemoryAging > 0) {
		return nil, fmt.Errorf("memory_floor and memory_aging need a memory_budget")
	}

	return &cfg, nil
}

// ResolveToken determines the GitHub token using the following precedence:
//  1. flagToken (--token CLI flag)
//  2. GITHUB_TOKEN environment variable
//  3. $CREDENTIALS_DIRECTORY/github-token (systemd-creds)
//  4. token_file from config
func ResolveToken(flagToken string, cfg *Config) (string, error) {
	// 1. CLI flag
	if flagToken != "" {
		return flagToken, nil
	}

	// 2. Environment variable
	if token := os.Getenv("GITHUB_TOKEN"); token != "" {
		return token, nil
	}

	// 3. systemd credentials directory
	if credDir := os.Getenv("CREDENTIALS_DIRECTORY"); credDir != "" {
		path := filepath.Join(credDir, "github-token")
		if data, err := os.ReadFile(path); err == nil {
			return strings.TrimSpace(string(data)), nil
		}
	}

	// 4. token_file from config
	if cfg.TokenFile != "" {
		data, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return "", fmt.Errorf("read token_file %q: %w", cfg.TokenFile, err)
		}
		return strings.TrimSpace(string(data)), nil
	}

	return "", fmt.Errorf("no token provided (use --token, GITHUB_TOKEN env var, systemd-creds, or token_file in config)")
}

// ResolveURL determines the GitHub URL using the following precedence:
//  1. flagURL (--url CLI flag)
//  2. url from config
func ResolveURL(flagURL string, cfg *Config) (string, error) {
	if flagURL != "" {
		return flagURL, nil
	}
	if cfg.URL != "" {
		return cfg.URL, nil
	}
	return "", fmt.Errorf("no URL provided (use --url flag or url in config)")
}

// ResolveRunnerURL returns the effective URL for a runner: the runner's own
// URL if set, otherwise the global URL resolved via ResolveURL.
func ResolveRunnerURL(flagURL string, cfg *Config, runner *RunnerConfig) (string, error) {
	if runner.URL != "" {
		return runner.URL, nil
	}
	return ResolveURL(flagURL, cfg)
}

// ResolveRunnerToken returns the effective token for a runner: if the runner
// has its own token_file it is read directly; otherwise the global token
// resolution chain is used.
func ResolveRunnerToken(flagToken string, cfg *Config, runner *RunnerConfig) (string, error) {
	if runner.TokenFile != "" {
		data, err := os.ReadFile(runner.TokenFile)
		if err != nil {
			return "", fmt.Errorf("read runner token_file %q: %w", runner.TokenFile, err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	return ResolveToken(flagToken, cfg)
}
