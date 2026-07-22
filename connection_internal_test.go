// Copyright (c) quickfixengine.org  All rights reserved.
//
// This file may be distributed under the terms of the quickfixengine.org
// license as defined by quickfixengine.org and appearing in the file
// LICENSE included in the packaging of this file.
//
// This file is provided AS IS with NO WARRANTY OF ANY KIND, INCLUDING
// THE WARRANTY OF DESIGN, MERCHANTABILITY AND FITNESS FOR A
// PARTICULAR PURPOSE.
//
// See http://www.quickfixengine.org/LICENSE for licensing information.
//
// Contact ask@quickfixengine.org if any conditions of this licensing
// are not clear to you.

package quickfix

import (
	"bytes"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// mockConn is a minimal net.Conn for exercising writeLoop. Write returns the
// error queued in writeErrs for that call (nil = success, message appended to
// buf). All methods are called only from the writeLoop goroutine; assertions
// read state after writeLoop returns.
type mockConn struct {
	buf         bytes.Buffer
	writeErrs   []error
	writeCalls  int
	deadlineErr error
	deadlines   int
	closeCalls  int
}

func (c *mockConn) Write(p []byte) (int, error) {
	call := c.writeCalls
	c.writeCalls++
	if call < len(c.writeErrs) && c.writeErrs[call] != nil {
		return 0, c.writeErrs[call]
	}
	return c.buf.Write(p)
}

func (c *mockConn) Close() error                      { c.closeCalls++; return nil }
func (c *mockConn) Read(_ []byte) (int, error)        { return 0, os.ErrClosed }
func (c *mockConn) LocalAddr() net.Addr               { return nil }
func (c *mockConn) RemoteAddr() net.Addr              { return nil }
func (c *mockConn) SetDeadline(_ time.Time) error     { return nil }
func (c *mockConn) SetReadDeadline(_ time.Time) error { return nil }
func (c *mockConn) SetWriteDeadline(_ time.Time) error {
	c.deadlines++
	return c.deadlineErr
}

func TestWriteLoopWithoutTimeout(t *testing.T) {
	conn := &mockConn{}
	msgOut := make(chan []byte)

	go func() {
		msgOut <- []byte("test msg 1 ")
		msgOut <- []byte("test msg 2 ")
		msgOut <- []byte("test msg 3")
		close(msgOut)
	}()
	writeLoop(conn, msgOut, 0, nullLog{})

	expected := "test msg 1 test msg 2 test msg 3"

	if conn.buf.String() != expected {
		t.Errorf("expected %v got %v", expected, conn.buf.String())
	}
	if conn.deadlines != 0 {
		t.Errorf("disabled timeout must not set a deadline, got %v calls", conn.deadlines)
	}
	if conn.closeCalls != 0 {
		t.Errorf("clean channel close must not close the connection, got %v Close calls", conn.closeCalls)
	}
}

func TestWriteLoopSetsDeadlineBeforeEveryWrite(t *testing.T) {
	conn := &mockConn{}
	msgOut := make(chan []byte, 3)
	msgOut <- []byte("one")
	msgOut <- []byte("two")
	msgOut <- []byte("three")
	close(msgOut)

	writeLoop(conn, msgOut, time.Second, nullLog{})

	if conn.deadlines != 3 {
		t.Errorf("expected a write deadline before each write, got %v calls", conn.deadlines)
	}
}

func TestWriteLoopWithoutTimeoutPreservesWriteErrorBehavior(t *testing.T) {
	conn := &mockConn{writeErrs: []error{os.ErrClosed}}
	msgOut := make(chan []byte, 2)
	msgOut <- []byte("failing msg")
	msgOut <- []byte("next msg")
	close(msgOut)

	writeLoop(conn, msgOut, 0, nullLog{})

	if conn.closeCalls != 0 {
		t.Errorf("disabled timeout must preserve the existing non-fatal write-error path, got %v Close calls", conn.closeCalls)
	}
	if conn.writeCalls != 2 {
		t.Errorf("disabled timeout must continue after a write error, got %v writes", conn.writeCalls)
	}
	if conn.buf.String() != "next msg" {
		t.Errorf("expected the next message to be written, got %q", conn.buf.String())
	}
}

// TestWriteLoopWriteErrorTeardown covers the opted-in fatal-write path: a write
// that fails (e.g. deadline exceeded because the peer stopped reading) must close
// the connection and drain messageOut so a session goroutine blocked in a
// send can reach its disconnect path, and writeLoop must return only once
// messageOut is closed. This is the escape hatch for the mutual
// resend-backpressure deadlock (both peers writing, neither reading).
func TestWriteLoopWriteErrorTeardown(t *testing.T) {
	conn := &mockConn{writeErrs: []error{os.ErrDeadlineExceeded}}
	msgOut := make(chan []byte)

	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		msgOut <- []byte("failing msg")
		// This send blocks until the teardown drain consumes it — exactly
		// the position of a session goroutine stuck mid-resend.
		msgOut <- []byte("queued msg")
		close(msgOut)
	}()

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		writeLoop(conn, msgOut, time.Second, nullLog{})
	}()

	select {
	case <-producerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("producer still blocked: writeLoop did not drain messageOut after a write error")
	}
	select {
	case <-loopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("writeLoop did not return after messageOut was drained and closed")
	}

	if conn.closeCalls != 1 {
		t.Errorf("expected the connection closed exactly once on write error, got %v", conn.closeCalls)
	}
	if conn.buf.Len() != 0 {
		t.Errorf("no bytes should reach the connection after a failed write, got %q", conn.buf.String())
	}
}

func TestWriteLoopDeadlineErrorTeardown(t *testing.T) {
	conn := &mockConn{deadlineErr: os.ErrInvalid}
	msgOut := make(chan []byte, 1)
	msgOut <- []byte("must not be written")
	close(msgOut)

	writeLoop(conn, msgOut, time.Second, nullLog{})

	if conn.writeCalls != 0 {
		t.Errorf("deadline failure must prevent an unbounded write, got %v writes", conn.writeCalls)
	}
	if conn.closeCalls != 1 {
		t.Errorf("deadline failure must close the connection once, got %v calls", conn.closeCalls)
	}
}

func TestWriteLoopBlockedWriteTimesOutAndDrainsProducer(t *testing.T) {
	conn, peer := net.Pipe()
	defer peer.Close()

	msgOut := make(chan []byte)
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		msgOut <- []byte("blocked write")
		msgOut <- []byte("queued behind blocked write")
		close(msgOut)
	}()

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		writeLoop(conn, msgOut, 100*time.Millisecond, nullLog{})
	}()

	select {
	case <-producerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("producer remained blocked after the socket write deadline")
	}
	select {
	case <-loopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("writeLoop did not return after draining the closed output channel")
	}
}

func TestReadLoop(t *testing.T) {
	msgIn := make(chan fixIn)
	stream := "hello8=FIX.4.09=5blah10=103garbage8=FIX.4.09=4foo10=103"

	parser := newParser(strings.NewReader(stream))
	go readLoop(parser, msgIn, nullLog{})

	var tests = []struct {
		expectedMsg   string
		channelClosed bool
	}{
		{expectedMsg: "8=FIX.4.09=5blah10=103"},
		{expectedMsg: "8=FIX.4.09=4foo10=103"},
		{channelClosed: true},
	}

	for _, test := range tests {
		msg, ok := <-msgIn
		switch {
		case !ok && !test.channelClosed:
			t.Error("Channel unexpectedly closed")
			fallthrough
		case !ok && test.channelClosed:
			continue
		}

		if msg.bytes.String() != test.expectedMsg {
			t.Errorf("Expected %v got %v", test.expectedMsg, msg.bytes.String())
		}
	}
}
