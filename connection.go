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
	"net"
	"time"
)

// writeTimeout bounds each socket write. A peer that stops reading — e.g.
// both sides of a session answering each other's resend requests at once,
// neither draining inbound (mutual TCP backpressure) — would otherwise block
// Write forever with no error and no timeout. Package-level so tests can
// shorten it.
var writeTimeout = 30 * time.Second

func writeLoop(connection net.Conn, messageOut chan []byte, log Log) {
	for {
		msg, ok := <-messageOut
		if !ok {
			return
		}

		if err := connection.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
			log.OnEvent(err.Error())
		}
		if _, err := connection.Write(msg); err != nil {
			log.OnEvent(err.Error())
			// A failed write is fatal to the connection. Tear it down in an
			// order that unwedges every dependent goroutine:
			//  1. Close the conn: readLoop's blocked Read fails and it
			//     closes msgIn.
			//  2. Drain messageOut: a session goroutine blocked in a
			//     sendBytes channel send (e.g. mid-resendMessages) unblocks,
			//     returns to its event loop, sees the closed msgIn, and runs
			//     onDisconnect — which closes messageOut and ends the drain.
			// Closing before draining is load-bearing: the drain terminates
			// only via that disconnect path.
			if closeErr := connection.Close(); closeErr != nil {
				log.OnEvent(closeErr.Error())
			}
			for range messageOut { //nolint:revive // discard until closed
			}
			return
		}
	}
}

func readLoop(parser *parser, msgIn chan fixIn, log Log) {
	defer close(msgIn)

	for {
		msg, err := parser.ReadMessage()
		if err != nil {
			log.OnEvent(err.Error())
			return
		}
		msgIn <- fixIn{msg, parser.lastRead}
	}
}
