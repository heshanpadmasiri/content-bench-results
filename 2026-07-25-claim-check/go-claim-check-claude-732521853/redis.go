package main

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

// redisClient is a tiny, dependency-free Redis client that speaks the RESP
// protocol. It dials a fresh connection per operation, which keeps the
// implementation simple and correct for the request-time usage here.
type redisClient struct {
	addr string
	db   int
}

func newRedisClient(addr string, db int) *redisClient {
	return &redisClient{addr: addr, db: db}
}

// errNil is returned by get when the key does not exist.
var errNil = errors.New("redis: nil")

func (c *redisClient) dial() (net.Conn, *bufio.Reader, error) {
	conn, err := net.DialTimeout("tcp", c.addr, 3*time.Second)
	if err != nil {
		return nil, nil, err
	}
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)
	if c.db != 0 {
		if err := writeCommand(conn, "SELECT", strconv.Itoa(c.db)); err != nil {
			conn.Close()
			return nil, nil, err
		}
		if _, err := readReply(r); err != nil {
			conn.Close()
			return nil, nil, err
		}
	}
	return conn, r, nil
}

// setEX stores value at key with a TTL in seconds.
func (c *redisClient) setEX(key, value string, ttlSeconds int) error {
	conn, r, err := c.dial()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := writeCommand(conn, "SET", key, value, "EX", strconv.Itoa(ttlSeconds)); err != nil {
		return err
	}
	_, err = readReply(r)
	return err
}

// get returns the value at key, or errNil if the key does not exist.
func (c *redisClient) get(key string) (string, error) {
	conn, r, err := c.dial()
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if err := writeCommand(conn, "GET", key); err != nil {
		return "", err
	}
	reply, err := readReply(r)
	if err != nil {
		return "", err
	}
	if reply == nil {
		return "", errNil
	}
	b, ok := reply.([]byte)
	if !ok {
		return "", fmt.Errorf("redis: unexpected GET reply type %T", reply)
	}
	return string(b), nil
}

// del deletes key.
func (c *redisClient) del(key string) error {
	conn, r, err := c.dial()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := writeCommand(conn, "DEL", key); err != nil {
		return err
	}
	_, err = readReply(r)
	return err
}

func writeCommand(conn net.Conn, args ...string) error {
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
	_, err := conn.Write(buf)
	return err
}

// readReply parses a single RESP reply. It returns:
//   - string for simple strings (+OK)
//   - int64 for integers (:N)
//   - []byte for bulk strings
//   - nil for a nil bulk/array
//   - []interface{} for arrays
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
	case '+':
		return string(line), nil
	case '-':
		return nil, fmt.Errorf("redis error: %s", string(line))
	case ':':
		n, err := strconv.ParseInt(string(line), 10, 64)
		if err != nil {
			return nil, err
		}
		return n, nil
	case '$':
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2) // include trailing CRLF
		if _, err := readFull(r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		arr := make([]interface{}, n)
		for i := 0; i < n; i++ {
			arr[i], err = readReply(r)
			if err != nil {
				return nil, err
			}
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("redis: unknown reply prefix %q", prefix)
	}
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	// strip trailing \r\n
	if len(line) >= 2 && line[len(line)-2] == '\r' {
		return line[:len(line)-2], nil
	}
	return line[:len(line)-1], nil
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
