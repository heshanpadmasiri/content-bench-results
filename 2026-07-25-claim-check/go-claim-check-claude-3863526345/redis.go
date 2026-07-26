package main

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

// redisClient is a tiny, dependency-free Redis client that speaks RESP over
// TCP. A fresh connection is opened per command, which keeps the client simple
// and stateless — appropriate for the low request volume in this benchmark.
type redisClient struct {
	addr string
}

func newRedisClient(addr string) *redisClient {
	return &redisClient{addr: addr}
}

// redisNil is returned by Get when the key does not exist.
var redisNil = errors.New("redis: nil")

func (c *redisClient) do(args ...string) (interface{}, error) {
	conn, err := net.DialTimeout("tcp", c.addr, 3*time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	// Encode the command as a RESP array of bulk strings.
	buf := make([]byte, 0, 64)
	buf = append(buf, '*')
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, '\r', '\n')
	for _, a := range args {
		buf = append(buf, '$')
		buf = strconv.AppendInt(buf, int64(len(a)), 10)
		buf = append(buf, '\r', '\n')
		buf = append(buf, a...)
		buf = append(buf, '\r', '\n')
	}
	if _, err := conn.Write(buf); err != nil {
		return nil, err
	}

	return readReply(bufio.NewReader(conn))
}

func readReply(r *bufio.Reader) (interface{}, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+': // simple string
		return line, nil
	case '-': // error
		return nil, fmt.Errorf("redis error: %s", line)
	case ':': // integer
		return strconv.ParseInt(line, 10, 64)
	case '$': // bulk string
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, redisNil
		}
		data := make([]byte, n+2) // include trailing CRLF
		if _, err := readFull(r, data); err != nil {
			return nil, err
		}
		return string(data[:n]), nil
	default:
		return nil, fmt.Errorf("redis: unexpected reply prefix %q", prefix)
	}
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	// Strip trailing CRLF.
	for len(line) > 0 && (line[len(line)-1] == '\n' || line[len(line)-1] == '\r') {
		line = line[:len(line)-1]
	}
	return line, nil
}

func readFull(r *bufio.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// SetEX stores value at key with the given TTL.
func (c *redisClient) SetEX(key, value string, ttl time.Duration) error {
	seconds := int64(ttl.Seconds())
	if seconds < 1 {
		seconds = 1
	}
	_, err := c.do("SET", key, value, "EX", strconv.FormatInt(seconds, 10))
	return err
}

// Get returns the value at key, or redisNil if the key is absent.
func (c *redisClient) Get(key string) (string, error) {
	reply, err := c.do("GET", key)
	if err != nil {
		return "", err
	}
	s, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redis: unexpected GET reply type %T", reply)
	}
	return s, nil
}

// Del removes key.
func (c *redisClient) Del(key string) error {
	_, err := c.do("DEL", key)
	return err
}
