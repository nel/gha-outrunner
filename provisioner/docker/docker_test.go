package docker

import (
	"io"
	"log/slog"
	"testing"

	outrunner "github.com/NetwindHQ/gha-outrunner"
)

func TestHostConfigNetwork(t *testing.T) {
	tests := []struct {
		network string
		want    string
	}{
		{"", ""}, // runtime default
		{"host", "host"},
		{"ci-net", "ci-net"},
	}
	for _, tt := range tests {
		hc := hostConfig(&outrunner.DockerImage{Image: "runner:latest", Network: tt.network})
		if string(hc.NetworkMode) != tt.want {
			t.Errorf("network %q: NetworkMode = %q, want %q", tt.network, hc.NetworkMode, tt.want)
		}
		if !hc.AutoRemove {
			t.Errorf("network %q: AutoRemove off", tt.network)
		}
	}
}

func TestHostConfigMounts(t *testing.T) {
	hc := hostConfig(&outrunner.DockerImage{
		Image:  "runner:latest",
		Mounts: []outrunner.DockerMount{{Source: "/var/cache/vcpkg", Target: "/opt/vcpkg-cache", ReadOnly: true}},
	})
	if len(hc.Mounts) != 1 {
		t.Fatalf("expected 1 mount, got %d", len(hc.Mounts))
	}
	m := hc.Mounts[0]
	if m.Source != "/var/cache/vcpkg" || m.Target != "/opt/vcpkg-cache" || !m.ReadOnly {
		t.Errorf("unexpected mount: %+v", m)
	}
}

func TestHostConfigUsernsAndMemory(t *testing.T) {
	hc := hostConfig(&outrunner.DockerImage{Image: "runner:latest"})
	if hc.UsernsMode != "" || hc.Memory != 0 {
		t.Errorf("defaults: UsernsMode = %q, Memory = %d, want both unset", hc.UsernsMode, hc.Memory)
	}

	hc = hostConfig(&outrunner.DockerImage{
		Image:    "runner:latest",
		Userns:   "keep-id:uid=1001,gid=1001",
		MemoryMB: 2048,
	})
	if hc.UsernsMode != "keep-id:uid=1001,gid=1001" {
		t.Errorf("UsernsMode = %q", hc.UsernsMode)
	}
	if hc.Memory != 2147483648 {
		t.Errorf("Memory = %d, want 2147483648", hc.Memory)
	}
}

func TestHostConfigDevicesAndGroups(t *testing.T) {
	hc := hostConfig(&outrunner.DockerImage{Image: "runner:latest"})
	if len(hc.Devices) != 0 || len(hc.GroupAdd) != 0 {
		t.Errorf("defaults: Devices = %v, GroupAdd = %v, want both empty", hc.Devices, hc.GroupAdd)
	}

	hc = hostConfig(&outrunner.DockerImage{
		Image:    "runner:latest",
		Devices:  []string{"/dev/kvm"},
		GroupAdd: []string{"keep-groups"},
	})
	if len(hc.Devices) != 1 {
		t.Fatalf("expected 1 device, got %d", len(hc.Devices))
	}
	d := hc.Devices[0]
	if d.PathOnHost != "/dev/kvm" || d.PathInContainer != "/dev/kvm" || d.CgroupPermissions != "rwm" {
		t.Errorf("unexpected device: %+v", d)
	}
	if len(hc.GroupAdd) != 1 || hc.GroupAdd[0] != "keep-groups" {
		t.Errorf("GroupAdd = %v, want [keep-groups]", hc.GroupAdd)
	}
}

func TestNewUsesTheRunnersHost(t *testing.T) {
	t.Setenv("DOCKER_HOST", "unix:///run/default/docker.sock")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	own, err := New(logger, "unix:///run/other/podman.sock")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = own.Close() }()
	if got := own.client.DaemonHost(); got != "unix:///run/other/podman.sock" {
		t.Errorf("runner host = %q, want its own", got)
	}

	shared, err := New(logger, "")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = shared.Close() }()
	if got := shared.client.DaemonHost(); got != "unix:///run/default/docker.sock" {
		t.Errorf("default host = %q, want DOCKER_HOST", got)
	}
}
