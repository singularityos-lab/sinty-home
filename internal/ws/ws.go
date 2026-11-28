package ws

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xa
)

var ErrClosed = errors.New("websocket closed")

type Conn struct {
	conn net.Conn
	r    *bufio.Reader
	wmu  sync.Mutex
}

func Dial(raw string, timeout time.Duration) (*Conn, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	host := u.Host
	var c net.Conn
	d := &net.Dialer{Timeout: timeout, KeepAlive: 15 * time.Second}
	switch u.Scheme {
	case "ws":
		if u.Port() == "" {
			host += ":80"
		}
		c, err = d.Dial("tcp", host)
	case "wss":
		if u.Port() == "" {
			host += ":443"
		}
		c, err = tls.DialWithDialer(d, "tcp", host, &tls.Config{ServerName: u.Hostname()})
	default:
		return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if err != nil {
		return nil, err
	}
	c.SetDeadline(time.Now().Add(timeout))
	key := make([]byte, 16)
	rand.Read(key)
	nonce := base64.StdEncoding.EncodeToString(key)
	path := u.RequestURI()
	fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", path, u.Host, nonce)
	r := bufio.NewReader(c)
	resp, err := http.ReadResponse(r, &http.Request{Method: "GET"})
	if err != nil {
		c.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		c.Close()
		return nil, fmt.Errorf("handshake: %s", resp.Status)
	}
	sum := sha1.Sum([]byte(nonce + guid))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		c.Close()
		return nil, errors.New("handshake: bad accept key")
	}
	c.SetDeadline(time.Time{})
	return &Conn{conn: c, r: r}, nil
}

func (c *Conn) Close() error {
	c.write(opClose, nil)
	return c.conn.Close()
}

func (c *Conn) WriteText(p []byte) error {
	return c.write(opText, p)
}

func (c *Conn) write(op byte, p []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	head := make([]byte, 2, 14)
	head[0] = 0x80 | op
	n := len(p)
	switch {
	case n < 126:
		head[1] = 0x80 | byte(n)
	case n < 1<<16:
		head[1] = 0x80 | 126
		head = binary.BigEndian.AppendUint16(head, uint16(n))
	default:
		head[1] = 0x80 | 127
		head = binary.BigEndian.AppendUint64(head, uint64(n))
	}
	mask := make([]byte, 4)
	rand.Read(mask)
	head = append(head, mask...)
	body := make([]byte, n)
	for i := range p {
		body[i] = p[i] ^ mask[i%4]
	}
	c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := c.conn.Write(append(head, body...))
	return err
}

func (c *Conn) ReadMessage() ([]byte, error) {
	var msg []byte
	for {
		fin, op, p, err := c.frame()
		if err != nil {
			return nil, err
		}
		switch op {
		case opPing:
			c.write(opPong, p)
			continue
		case opPong:
			continue
		case opClose:
			c.conn.Close()
			return nil, ErrClosed
		case opText, opBinary, opContinuation:
			msg = append(msg, p...)
			if fin {
				return msg, nil
			}
		}
	}
}

func (c *Conn) frame() (bool, byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(c.r, h[:]); err != nil {
		return false, 0, nil, err
	}
	fin := h[0]&0x80 != 0
	op := h[0] & 0x0f
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(c.r, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(c.r, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	if n > 64<<20 {
		return false, 0, nil, fmt.Errorf("frame of %d bytes", n)
	}
	var mask []byte
	if h[1]&0x80 != 0 {
		mask = make([]byte, 4)
		if _, err := io.ReadFull(c.r, mask); err != nil {
			return false, 0, nil, err
		}
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(c.r, p); err != nil {
		return false, 0, nil, err
	}
	if mask != nil {
		for i := range p {
			p[i] ^= mask[i%4]
		}
	}
	return fin, op, p, nil
}

func HTTPURL(ws string, path string) string {
	s := strings.Replace(ws, "wss://", "https://", 1)
	s = strings.Replace(s, "ws://", "http://", 1)
	if u, err := url.Parse(s); err == nil {
		u.Path = path
		u.RawQuery = ""
		return u.String()
	}
	return s
}
