package cli

import (
	"errors"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

func TestParseREADMEExamples(t *testing.T) {
	cfg, _, err := Parse([]string{
		"--listen-source", "tcp://127.0.0.1:9000",
		"--destination", "file:///tmp/capture.bin",
		"--listen-destination", "tcp://127.0.0.1:9001",
		"--packet-size", "1200",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source != (urifan.Endpoint{URI: "tcp://127.0.0.1:9000", Mode: urifan.Listen}) || len(cfg.Destinations) != 2 ||
		cfg.Destinations[1].Mode != urifan.Listen || cfg.PacketSize != 1200 {
		t.Errorf("cfg = %+v", cfg)
	}
	cfg, _, err = Parse([]string{"--connect-source", "tcp://127.0.0.1:8000", "--connect-destination", "tcp://127.0.0.1:8001"})
	if err != nil || cfg.Source.Mode != urifan.Open || cfg.Destinations[0].Mode != urifan.Open {
		t.Errorf("connect example: %+v %v", cfg, err)
	}
	cfg, _, err = Parse([]string{"--source", "udp://127.0.0.1:5000", "--destination", "udp://127.0.0.1:5001", "--destination", "udp://127.0.0.1:5002"})
	if err != nil || len(cfg.Destinations) != 2 {
		t.Errorf("udp example: %+v %v", cfg, err)
	}
}

func TestParseModifiersAndOptions(t *testing.T) {
	cfg, opts, err := Parse([]string{
		"--source=fifo:///tmp/in", "--create-fifo",
		"--destination", "file:///tmp/a", "--append",
		"--destination", "file:///tmp/b", "--truncate",
		"--destination", "udp://127.0.0.1:9", "--max-datagram", "1400",
		"--queue-bytes", "8MiB", "--max-retained=1G", "--flush-interval", "5ms",
		"--shutdown-timeout", "2s", "--connect-timeout", "1s", "--queue-packets", "10",
		"--max-destinations", "5", "--max-listeners", "3", "--max-pending", "2", "--event-buffer", "7", "--quiet",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Source.CreateFIFO || cfg.Destinations[0].FileMode != urifan.Append || cfg.Destinations[1].FileMode != urifan.Truncate ||
		cfg.Destinations[2].MaxDatagram != 1400 || cfg.QueueBytes != 8<<20 || cfg.MaxRetainedBytes != 1<<30 ||
		cfg.FlushInterval != 5*time.Millisecond || cfg.ShutdownTimeout != 2*time.Second || cfg.ConnectTimeout != time.Second ||
		cfg.QueuePackets != 10 || cfg.MaxDestinations != 5 || cfg.MaxListeners != 3 || cfg.MaxPending != 2 || cfg.EventBuffer != 7 || !opts.Quiet {
		t.Errorf("cfg = %+v opts = %+v", cfg, opts)
	}
}

func TestParseErrors(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"--destination", "file:///tmp/a"},
		{"--source", "file:///tmp/a"},
		{"--source", "file:///tmp/a", "--source", "file:///tmp/b", "--destination", "file:///tmp/c"},
		{"--append", "--source", "file:///tmp/a", "--destination", "file:///tmp/c"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--bogus"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--packet-size", "x"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--packet-size"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--append=yes"},
		{"--source", "file:///tmp/a", "--destination", "udp://127.0.0.1:9", "--append"},
		{"--listen-source", "udp://127.0.0.1:9", "--destination", "file:///tmp/c"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--queue-bytes", "-1"},
		{"--source", "file:///tmp/a", "--destination", "file:///tmp/c", "--flush-interval", "0"},
		{"positional"},
	} {
		if _, _, err := Parse(args); err == nil {
			t.Errorf("Parse(%q) succeeded", args)
		}
	}
	_, _, err := Parse([]string{"--source", "file:///tmp/a", "--destination", "udp://127.0.0.1:9", "--max-datagram", "100"})
	if !errors.Is(err, urifan.ErrConfig) {
		t.Errorf("packet size above datagram ceiling = %v, want ErrConfig", err)
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"1": 1, "4K": 4096, "4KiB": 4096, "4m": 4 << 20, "2G": 2 << 30, "10B": 10} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v", in, got, err)
		}
	}
	for _, in := range []string{"", "0", "-1", "x", "1T"} {
		if _, err := parseSize(in); err == nil {
			t.Errorf("parseSize(%q) succeeded", in)
		}
	}
}
