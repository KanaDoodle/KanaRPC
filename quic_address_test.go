package kanarpc

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/KanaDoodle/KanaRPC/internal/testcert"
)

func testFDCount() int {
	for _, path := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(path)
		if err == nil {
			return len(entries)
		}
	}
	return -1
}

func TestQUICAddressResolutionBudgetAndFamily(t *testing.T) {
	for _, tc := range []struct{ address, ip, host string }{{"127.0.0.1:443", "127.0.0.1", "127.0.0.1"}, {"[::1]:443", "::1", "::1"}, {"[::ffff:127.0.0.1]:443", "127.0.0.1", "::ffff:127.0.0.1"}, {"[fe80::1%lo0]:443", "fe80::1", "fe80::1%lo0"}} {
		address, host, err := resolveQUICAddress(context.Background(), tc.address, net.DefaultResolver)
		require(t, err)
		if address.IP.String() != tc.ip || host != tc.host || address.Port != 443 {
			t.Fatal(address, host)
		}
	}
	entered := make(chan struct{}, 4)
	resolver := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, _, err := resolveQUICAddress(ctx, "budget.invalid.:443", resolver); done <- err }()
	signal(t, entered)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("resolution escaped caller budget", err)
	}
	for _, bad := range []string{"missing-port", ":443", "localhost:-1", "localhost:65536"} {
		if _, _, err := resolveQUICAddress(context.Background(), bad, net.DefaultResolver); err == nil {
			t.Fatal("accepted invalid address", bad)
		}
	}
}

func TestQUICOwnedPacketCloseFailureAndPeerShutdown(t *testing.T) {
	s, c, _ := startQUIC(t, ServerConfig{}, QUICConfig{}, echo)
	if c.packet == nil {
		t.Fatal("packet ownership absent")
	}
	s.Close()
	<-c.conn.Context().Done()
	eventually(t, func() bool { return errors.Is(c.packet.SetReadDeadline(time.Now()), net.ErrClosed) })
	c.Close()
	if !errors.Is(c.packet.SetWriteDeadline(time.Now()), net.ErrClosed) {
		t.Fatal("Close retained packet")
	}
	blackhole, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require(t, err)
	defer blackhole.Close()
	credentials, err := testcert.New()
	require(t, err)
	before := testFDCount()
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, err = DialQUIC(ctx, blackhole.LocalAddr().String(), TLSOptions{Config: credentials.Client}, QUICConfig{}, ClientConfig{})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return testFDCount() <= before })
	if after := testFDCount(); before >= 0 && after > before {
		t.Fatal("failed handshakes retained file descriptors", before, after)
	}
}

func TestQUICHostnameInferenceAndIPv6AfterFamilySelection(t *testing.T) {
	for _, host := range []string{"localhost", "::1"} {
		t.Run(host, func(t *testing.T) {
			credentials, err := testcert.New()
			require(t, err)
			credentials.Client.ServerName = ""
			s, err := NewServer(ServerConfig{})
			require(t, err)
			echo(s)
			address := "127.0.0.1:0"
			if host == "::1" {
				address = "[::1]:0"
			}
			l, err := ListenQUIC(address, TLSOptions{Config: credentials.Server}, QUICConfig{})
			require(t, err)
			done := make(chan error, 1)
			go func() { done <- s.ServeQUIC(l) }()
			eventually(t, s.Ready)
			defer func() {
				s.Close()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				require(t, s.Wait(ctx))
				require(t, <-done)
			}()
			_, port, err := net.SplitHostPort(l.Addr().String())
			require(t, err)
			c, err := DialQUIC(context.Background(), net.JoinHostPort(host, port), TLSOptions{Config: credentials.Client}, QUICConfig{}, ClientConfig{})
			require(t, err)
			defer c.Close()
			var out int
			require(t, c.Call(context.Background(), "/demo/echo", 1, &out))
			if out != 1 {
				t.Fatal(out)
			}
			is4 := c.conn.LocalAddr().(*net.UDPAddr).IP.To4() != nil
			if is4 != (host != "::1") {
				t.Fatal("wrong address family", c.conn.LocalAddr())
			}
		})
	}
}

func FuzzQUICLiteralAddress(f *testing.F) {
	f.Add("127.0.0.1:443")
	f.Add("[::1]:443")
	f.Add("[::ffff:127.0.0.1]:0")
	f.Add("[fe80::1%lo0]:65535")
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 1024 {
			return
		}
		host, _, err := net.SplitHostPort(input)
		if err != nil {
			return
		}
		literal, err := netip.ParseAddr(host)
		if err != nil {
			return
		}
		// Literal-only inputs never issue DNS traffic.
		address, name, err := resolveQUICAddress(context.Background(), input, net.DefaultResolver)
		if err == nil && (name != host || address.Port < 0 || address.Port > 65535 || address.IP.String() != literal.Unmap().WithZone("").String() || address.Zone != literal.Unmap().Zone()) {
			t.Fatal(input, address, name)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := resolveQUICAddress(ctx, input, net.DefaultResolver); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
