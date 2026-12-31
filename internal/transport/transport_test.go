package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"
)

var ctx = context.Background()

// echo accepts one connection and sends back what it reads.
func echo(t *testing.T, l net.Listener) {
	t.Helper()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		_, _ = io.Copy(c, c)
	}()
}

func roundTrip(t *testing.T, c net.Conn) {
	t.Helper()
	if _, err := c.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "hello" {
		t.Fatalf("got %q, %v", buf, err)
	}
}

func TestTCP(t *testing.T) {
	tr := &TCP{Addr: "127.0.0.1:0"}
	l, err := tr.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	echo(t, l)
	c, err := tr.Dial(ctx, l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	roundTrip(t, c)
}

// testCert returns a self-signed certificate for 127.0.0.1 and a pool
// that trusts it.
func testCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "node"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

func TestMutualTLS(t *testing.T) {
	cert, pool := testCert(t)
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}
	tr := &TCP{Addr: "127.0.0.1:0", TLS: cfg}
	l, err := tr.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	echo(t, l)
	c, err := tr.Dial(ctx, l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	roundTrip(t, c)

	// A client without a certificate is turned away.
	echo(t, l)
	stranger := &TCP{TLS: &tls.Config{RootCAs: pool}}
	c2, err := stranger.Dial(ctx, l.Addr().String())
	if err == nil {
		defer func() { _ = c2.Close() }()
		_ = c2.SetDeadline(time.Now().Add(5 * time.Second))
		_, _ = c2.Write([]byte("hello"))
		if _, err = io.ReadFull(c2, make([]byte, 5)); err == nil {
			t.Fatal("a client without a certificate got through")
		}
	}
}

func TestNetwork(t *testing.T) {
	n := NewNetwork()
	a, b := n.Transport("a"), n.Transport("b")
	if _, err := a.Dial(ctx, "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("dial without listener: %v", err)
	}
	l, err := b.Listen()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Listen(); !errors.Is(err, ErrAddrInUse) {
		t.Fatalf("second listen: %v", err)
	}
	if l.Addr().String() != "b" || l.Addr().Network() != "mem" {
		t.Fatalf("addr %v", l.Addr())
	}
	echo(t, l)
	c, err := a.Dial(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	if c.LocalAddr().String() != "a" || c.RemoteAddr().String() != "b" {
		t.Fatalf("addrs %v %v", c.LocalAddr(), c.RemoteAddr())
	}
	n.SetDelay(time.Millisecond)
	roundTrip(t, c)
	n.SetDelay(0)

	n.Partition("b", "a")
	if _, err := c.Write([]byte("x")); err == nil {
		t.Fatal("write on a cut connection succeeded")
	}
	if _, err := a.Dial(ctx, "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("dial across a partition: %v", err)
	}
	n.Heal("a", "b")
	echo(t, l)
	c, err = a.Dial(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c)
	_ = c.Close()

	n.Partition("a", "b")
	n.HealAll()
	echo(t, l)
	if c, err = a.Dial(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()

	_ = l.Close()
	_ = l.Close()
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("accept after close: %v", err)
	}
	if _, err := a.Dial(ctx, "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("dial after close: %v", err)
	}
}

func TestDialHonoursContext(t *testing.T) {
	n := NewNetwork()
	l, _ := n.Transport("b").Listen()
	defer func() { _ = l.Close() }()
	// Nobody accepts, so the dial waits until the context ends.
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := n.Transport("a").Dial(cctx, "b"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}
