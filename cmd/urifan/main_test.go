package main_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "urifan-bin")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "urifan")
	build := exec.Command("go", "build", "-o", binary, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

const timeout = 10 * time.Second

type proc struct {
	cmd   *exec.Cmd
	mu    sync.Mutex
	cond  *sync.Cond
	lines []string
	eof   bool
	exit  chan int
}

func run(t *testing.T, args ...string) *proc {
	t.Helper()
	p := &proc{cmd: exec.Command(binary, args...), exit: make(chan int, 1)}
	p.cond = sync.NewCond(&p.mu)
	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.cmd.Stdout = io.Discard
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		s := bufio.NewScanner(stderr)
		for s.Scan() {
			p.mu.Lock()
			p.lines = append(p.lines, s.Text())
			p.cond.Broadcast()
			p.mu.Unlock()
		}
		p.mu.Lock()
		p.eof = true
		p.cond.Broadcast()
		p.mu.Unlock()
		p.cmd.Wait()
		p.exit <- p.cmd.ProcessState.ExitCode()
	}()
	t.Cleanup(func() { p.cmd.Process.Kill() })
	return p
}

// line waits for the first stderr line matching re and returns submatches.
func (p *proc) line(t *testing.T, re string) []string {
	t.Helper()
	rx := regexp.MustCompile(re)
	timer := time.AfterFunc(timeout, func() { p.mu.Lock(); p.cond.Broadcast(); p.mu.Unlock() })
	defer timer.Stop()
	deadline := time.Now().Add(timeout)
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		for _, l := range p.lines {
			if m := rx.FindStringSubmatch(l); m != nil {
				return m
			}
		}
		if p.eof || time.Now().After(deadline) {
			t.Fatalf("no stderr line matching %q; got:\n%s", re, strings.Join(p.lines, "\n"))
		}
		p.cond.Wait()
	}
}

func (p *proc) count(re string) int {
	rx := regexp.MustCompile(re)
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, l := range p.lines {
		if rx.MatchString(l) {
			n++
		}
	}
	return n
}

func (p *proc) waitCount(t *testing.T, re string, n int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for p.count(re) < n {
		if time.Now().After(deadline) {
			t.Fatalf("fewer than %d lines matching %q", n, re)
		}
		time.Sleep(time.Millisecond)
	}
}

func (p *proc) wait(t *testing.T) int {
	t.Helper()
	select {
	case c := <-p.exit:
		return c
	case <-time.After(timeout):
		t.Fatal("urifan did not exit")
		return -1
	}
}

func (p *proc) signal(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
}

func shortDir(t *testing.T) string {
	d, err := os.MkdirTemp("/tmp", "urifancli")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func random(n int) []byte { b := make([]byte, n); rand.Read(b); return b }

func readAll(t *testing.T, c net.Conn) chan []byte {
	ch := make(chan []byte, 1)
	go func() { b, _ := io.ReadAll(c); ch <- b }()
	return ch
}

// Library/CLI parity: the same configuration yields identical results.
func TestCLIAndLibraryParityFileFanout(t *testing.T) {
	dir := shortDir(t)
	in := filepath.Join(dir, "in")
	payload := random(300000)
	os.WriteFile(in, payload, 0600)
	p := run(t, "--source", "file://"+in, "--destination", "file://"+dir+"/cli-a", "--destination", "file://"+dir+"/cli-b", "--packet-size", "1316")
	if code := p.wait(t); code != 0 {
		t.Fatalf("exit %d", code)
	}
	err := urifan.Run(context.Background(), urifan.Config{
		Source:       urifan.Endpoint{URI: "file://" + in},
		Destinations: []urifan.Endpoint{{URI: "file://" + dir + "/lib-a"}, {URI: "file://" + dir + "/lib-b"}},
		PacketSize:   1316,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"cli-a", "cli-b", "lib-a", "lib-b"} {
		if got, _ := os.ReadFile(filepath.Join(dir, name)); !bytes.Equal(got, payload) {
			t.Errorf("%s differs (%d bytes)", name, len(got))
		}
	}
}

// CLI listeners, live clients, graceful SIGINT stop and exit 0.
func TestCLIListenersAndGracefulInterrupt(t *testing.T) {
	dir := shortDir(t)
	p := run(t, "--listen-source", "tcp://127.0.0.1:0", "--listen-destination", "tcp://127.0.0.1:0",
		"--listen-destination", "unix://"+dir+"/d.sock", "--destination", "file://"+dir+"/cap")
	srcAddr := p.line(t, `listening tcp://127\.0\.0\.1:0 on (\S+)`)[1]
	// Two tcp://127.0.0.1:0 listeners: find the destination one by order.
	addrs := regexp.MustCompile(`listening tcp://127\.0\.0\.1:0 on (\S+)`)
	p.waitCount(t, `listening `, 3)
	var tcpAddrs []string
	p.mu.Lock()
	for _, l := range p.lines {
		if m := addrs.FindStringSubmatch(l); m != nil {
			tcpAddrs = append(tcpAddrs, m[1])
		}
	}
	p.mu.Unlock()
	// Destination listeners bind before the source listener.
	destAddr := tcpAddrs[0]
	srcAddr = tcpAddrs[1]
	d1, err := net.Dial("tcp", destAddr)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := net.Dial("unix", dir+"/d.sock")
	if err != nil {
		t.Fatal(err)
	}
	p.waitCount(t, `destination-added`, 3)
	r1, r2 := readAll(t, d1), readAll(t, d2)
	src, err := net.Dial("tcp", srcAddr)
	if err != nil {
		t.Fatal(err)
	}
	payload := random(200000)
	src.Write(payload)
	src.Close()
	p.line(t, `source-disconnected`)
	p.signal(t)
	if code := p.wait(t); code != 0 {
		t.Fatalf("exit %d", code)
	}
	for i, ch := range []chan []byte{r1, r2} {
		if got := <-ch; !bytes.Equal(got, payload) {
			t.Errorf("client %d got %d bytes", i, len(got))
		}
	}
	if got, _ := os.ReadFile(dir + "/cap"); !bytes.Equal(got, payload) {
		t.Errorf("file got %d bytes", len(got))
	}
}

func TestCLIUsageAndStartupExitCodes(t *testing.T) {
	dir := shortDir(t)
	for _, args := range [][]string{
		{},
		{"--bogus"},
		{"--source", "file:///tmp/x"},
		{"--listen-source", "udp://127.0.0.1:0", "--destination", "file:///tmp/x"},
		{"--source", "file:///tmp/x", "--destination", "udp://127.0.0.1:9", "--max-datagram", "10"},
	} {
		p := run(t, args...)
		if code := p.wait(t); code != 2 {
			t.Errorf("%q: exit %d, want 2", args, code)
		}
	}
	existing := filepath.Join(dir, "existing")
	os.WriteFile(existing, []byte("keep"), 0600)
	p := run(t, "--source", "udp://127.0.0.1:0", "--destination", "file://"+existing)
	if code := p.wait(t); code != 3 {
		t.Errorf("existing output: exit %d, want 3", code)
	}
	p.line(t, `startup failed`)
	if b, _ := os.ReadFile(existing); string(b) != "keep" {
		t.Error("existing file modified")
	}
	for _, flag := range []string{"--help", "--version"} {
		if code := run(t, flag).wait(t); code != 0 {
			t.Errorf("%s: exit %d", flag, code)
		}
	}
}

// Unexpected destination loss makes the final status nonzero even though
// healthy destinations continue to normal completion.
func TestCLIExitStatusAfterDestinationLoss(t *testing.T) {
	p := run(t, "--listen-source", "tcp://127.0.0.1:0", "--listen-destination", "tcp://127.0.0.1:0")
	p.waitCount(t, `listening `, 2)
	addrs := regexp.MustCompile(`listening tcp://127\.0\.0\.1:0 on (\S+)`)
	var tcpAddrs []string
	p.mu.Lock()
	for _, l := range p.lines {
		if m := addrs.FindStringSubmatch(l); m != nil {
			tcpAddrs = append(tcpAddrs, m[1])
		}
	}
	p.mu.Unlock()
	gone, err := net.Dial("tcp", tcpAddrs[0])
	if err != nil {
		t.Fatal(err)
	}
	keep, err := net.Dial("tcp", tcpAddrs[0])
	if err != nil {
		t.Fatal(err)
	}
	p.waitCount(t, `destination-added`, 2)
	kept := readAll(t, keep)
	gone.(*net.TCPConn).SetLinger(0)
	gone.Close()
	src, err := net.Dial("tcp", tcpAddrs[1])
	if err != nil {
		t.Fatal(err)
	}
	chunk := random(4096)
	sent := 0
	for p.count(`error: destination-removed`) == 0 {
		src.Write(chunk)
		sent += len(chunk)
		if sent > 256<<20 {
			t.Fatal("loss not detected")
		}
		time.Sleep(time.Millisecond) // pacing only; correctness waits on the log line
	}
	src.Close()
	p.line(t, `source-disconnected`)
	p.signal(t)
	if code := p.wait(t); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	if got := <-kept; len(got) != sent {
		t.Errorf("healthy client got %d of %d bytes", len(got), sent)
	}
}

func slowFIFO(t *testing.T) string {
	dir := shortDir(t)
	fifo := filepath.Join(dir, "slow.fifo")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	r, err := os.OpenFile(fifo, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return fifo
}

func fillSlow(t *testing.T, p *proc) {
	t.Helper()
	srcAddr := p.line(t, `listening tcp://127\.0\.0\.1:0 on (\S+)`)[1]
	p.line(t, `destination-added`)
	src, err := net.Dial("tcp", srcAddr)
	if err != nil {
		t.Fatal(err)
	}
	src.Write(random(1 << 20))
	src.Close()
	p.line(t, `source-disconnected`)
}

func TestCLIShutdownTimeoutExitCode(t *testing.T) {
	fifo := slowFIFO(t)
	p := run(t, "--listen-source", "tcp://127.0.0.1:0", "--destination", "fifo://"+fifo,
		"--queue-packets", "4096", "--queue-bytes", "64M", "--packet-size", "4096", "--shutdown-timeout", "200ms")
	fillSlow(t, p)
	p.signal(t)
	if code := p.wait(t); code != 4 {
		t.Errorf("exit %d, want 4", code)
	}
	p.line(t, `shutdown-timeout`)
}

func TestCLISecondInterruptAborts(t *testing.T) {
	fifo := slowFIFO(t)
	p := run(t, "--listen-source", "tcp://127.0.0.1:0", "--destination", "fifo://"+fifo,
		"--queue-packets", "4096", "--queue-bytes", "64M", "--packet-size", "4096", "--shutdown-timeout", "1h")
	fillSlow(t, p)
	p.signal(t)
	p.line(t, `stopping gracefully`) // signals are not queued; wait before the second
	p.signal(t)
	if code := p.wait(t); code != 130 {
		t.Errorf("exit %d, want 130", code)
	}
}

// Diagnostics never enter forwarded payloads: stdout carries nothing and
// destinations receive only source bytes (checked by the parity tests).
func TestCLIQuietLogsOnlyProblems(t *testing.T) {
	dir := shortDir(t)
	in := filepath.Join(dir, "in")
	os.WriteFile(in, []byte("x"), 0600)
	p := run(t, "--quiet", "--source", "file://"+in, "--destination", "file://"+dir+"/out")
	if code := p.wait(t); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if n := p.count(`info:`); n != 0 {
		t.Errorf("quiet mode printed %d info lines", n)
	}
	_ = fmt.Sprint
}
