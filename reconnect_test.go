package redis_ipc

import (
	"fmt"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func reconnectRedis(t *testing.T) int {
	t.Helper()
	port, _ := restartableRedis(t)
	return port
}

// restartableRedis starts a private redis-server and returns its port and a
// function that replaces it with a fresh, empty instance on the same port.
func restartableRedis(t *testing.T) (int, func()) {
	t.Helper()
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not installed")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	dir := t.TempDir()
	var cmd *exec.Cmd
	start := func() {
		cmd = exec.Command("redis-server", "--bind", "127.0.0.1", "--port", strconv.Itoa(port), "--save", "", "--appendonly", "no", "--dir", dir)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if !waitFor(t, 5*time.Second, func() bool {
			conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
			if err != nil {
				return false
			}
			_ = conn.Close()
			return true
		}) {
			t.Fatal("redis-server did not start")
		}
	}
	stop := func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }
	start()
	t.Cleanup(func() { stop() })
	return port, func() { stop(); start() }
}

func TestReconnectDeliversNotificationsAfterSnapshot(t *testing.T) {
	port := reconnectRedis(t)
	client, err := New(WithAddress("127.0.0.1"), WithPort(port))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.HSet("ordering:test", "state", "old"); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	updated := make(chan string, 10)
	w := client.NewHashWatcher("ordering:test")
	w.OnField("state", func(value string) error {
		if value == "snapshot" {
			close(entered)
			<-release
		}
		updated <- value
		return nil
	})
	if err := w.StartWithSync(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	<-updated
	if err := client.HSet("ordering:test", "state", "snapshot"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do("CLIENT", "KILL", "TYPE", "pubsub"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot not delivered")
	}
	if err := client.NewHashPublisher("ordering:test").Set("state", "live", Sync()); err != nil {
		t.Fatal(err)
	}
	// The deferred close releases the blocked callback after the test starts
	// consuming its values; explicitly release it here for the ordering check.
	release <- struct{}{}
	for _, want := range []string{"snapshot", "live"} {
		select {
		case got := <-updated:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("missing %q", want)
		}
	}
}

func TestReconnectRetriesFailedSnapshot(t *testing.T) {
	port := reconnectRedis(t)
	client, err := New(WithAddress("127.0.0.1"), WithPort(port))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.HSet("retry:test", "state", "old"); err != nil {
		t.Fatal(err)
	}
	updated := make(chan string, 10)
	w := client.NewHashWatcher("retry:test")
	w.OnField("state", func(value string) error { updated <- value; return nil })
	if err := w.StartWithSync(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	<-updated
	if err := client.HSet("retry:test", "state", "new"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do("ACL", "SETUSER", "default", "-hgetall"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do("CLIENT", "KILL", "TYPE", "pubsub"); err != nil {
		t.Fatal(err)
	}
	// Confirm the reconnected watcher actually tried and failed the snapshot.
	if !waitFor(t, 5*time.Second, func() bool {
		entries, err := client.Do("ACL", "LOG", "10")
		return err == nil && strings.Contains(fmt.Sprint(entries), "hgetall")
	}) {
		t.Fatal("reconnected watcher did not attempt the denied snapshot")
	}
	if _, err := client.Do("ACL", "SETUSER", "default", "+hgetall"); err != nil {
		t.Fatal(err)
	}
	select {
	case value := <-updated:
		if value != "new" {
			t.Fatalf("resynced %q, want new", value)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot was not retried")
	}
}

func TestHashWatchersResyncAfterPubsubReconnect(t *testing.T) {
	port := reconnectRedis(t)
	client, err := New(WithAddress("127.0.0.1"), WithPort(port))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.HSet("reconnect:test", "state", "old"); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet("reconnect:test", "deleted", "present"); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet("reconnect:test", "unchanged", "open"); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	got := map[string]string{}
	fieldCalls := map[string]int{}
	var calls int
	w := client.NewHashWatcher("reconnect:test")
	w.OnAny(func(field, value string) error {
		mu.Lock()
		defer mu.Unlock()
		got[field] = value
		fieldCalls[field]++
		calls++
		return nil
	})
	if err := w.StartWithSync(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	var second atomic.Int32
	w2 := client.NewHashWatcher("reconnect:test")
	w2.OnField("state", func(value string) error {
		if value == "new" {
			second.Add(1)
		}
		return nil
	})
	if err := w2.StartWithSync(); err != nil {
		t.Fatal(err)
	}
	defer w2.Stop()
	var eventsOnly atomic.Int32
	w3 := client.NewHashWatcher("reconnect:test")
	w3.OnField("state", func(string) error { eventsOnly.Add(1); return nil })
	if err := w3.Start(); err != nil {
		t.Fatal(err)
	}
	defer w3.Stop()
	mu.Lock()
	initial := calls
	mu.Unlock()
	if initial != 3 {
		t.Fatalf("initial callbacks = %d, want 3", initial)
	}

	// Update the hash without publishing, then disconnect the subscription.
	// Only reconnect reconciliation can deliver these values.
	if err := client.HSet("reconnect:test", "state", "new"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do("HDEL", "reconnect:test", "deleted"); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet("reconnect:test", "empty", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do("CLIENT", "KILL", "TYPE", "pubsub"); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 8*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return got["state"] == "new" && got["deleted"] == "" && got["empty"] == "" && calls >= initial+3 && second.Load() == 1
	}) {
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("reconnect snapshot missing: values=%v calls=%d", got, calls)
	}
	mu.Lock()
	unchangedCalls := fieldCalls["unchanged"]
	mu.Unlock()
	if unchangedCalls != 1 {
		t.Fatalf("unchanged field replayed %d times", unchangedCalls)
	}
	if got := eventsOnly.Load(); got != 0 {
		t.Fatalf("Start watcher received %d snapshot callbacks", got)
	}
	if err := client.NewHashPublisher("reconnect:test").Set("state", "live", Sync()); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 3*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return got["state"] == "live" }) {
		t.Fatal("live notification missing after reconnect")
	}
}

// Change detection must not trust values cached against a Redis instance
// that has since been replaced and lost them.
func TestSetIfChangedAfterRedisRestart(t *testing.T) {
	port, restart := restartableRedis(t)
	client, err := New(WithAddress("127.0.0.1"), WithPort(port))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	pub := client.NewHashPublisher("restart:test")

	if changed, err := pub.SetIfChanged("g", "x"); err != nil || !changed {
		t.Fatalf("first SetIfChanged = %v, %v", changed, err)
	}
	if _, err := pub.SetManyIfChanged(map[string]any{"m": "y"}); err != nil {
		t.Fatal(err)
	}
	tx := client.NewTx()
	tx.HashSetManyIfChanged(pub, map[string]any{"t": "z"})
	if err := tx.Exec(); err != nil {
		t.Fatal(err)
	}

	restart()
	if !waitFor(t, 5*time.Second, func() bool { return client.Ping() == nil }) {
		t.Fatal("client did not reconnect")
	}

	if changed, err := pub.SetIfChanged("g", "x"); err != nil || !changed {
		t.Fatalf("SetIfChanged after restart = %v, %v; want true", changed, err)
	}
	if changed, err := pub.SetManyIfChanged(map[string]any{"m": "y"}); err != nil || len(changed) != 1 {
		t.Fatalf("SetManyIfChanged after restart = %v, %v; want [m]", changed, err)
	}
	tx = client.NewTx()
	if changed := tx.HashSetManyIfChanged(pub, map[string]any{"t": "z"}); len(changed) != 1 {
		t.Fatalf("Tx changed fields after restart = %v; want [t]", changed)
	}
	if err := tx.Exec(); err != nil {
		t.Fatal(err)
	}
	got, err := pub.GetAll()
	if err != nil {
		t.Fatal(err)
	}
	if got["g"] != "x" || got["m"] != "y" || got["t"] != "z" {
		t.Fatalf("hash after restart = %v", got)
	}
}
