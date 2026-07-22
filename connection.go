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

func writeLoop(connection net.Conn, messageOut chan []byte, writeTimeout time.Duration, log Log) {
	for {
		msg, ok := <-messageOut
		if !ok {
			return
		}

		if writeTimeout > 0 {
			if err := connection.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
				log.OnEvent(err.Error())
				closeAndDrainConnection(connection, messageOut, log)
				return
			}
		}
		if _, err := connection.Write(msg); err != nil {
			log.OnEvent(err.Error())
			if writeTimeout > 0 {
				closeAndDrainConnection(connection, messageOut, log)
				return
			}
		}
	}
}

// closeAndDrainConnection tears down a failed writer in an order that
// unwedges the session and reader goroutines. Closing the connection makes the
// reader fail and eventually disconnect the session. Draining messageOut lets
// a session blocked mid-resend finish sending, observe that disconnect, and
// close messageOut. Closing before draining is therefore load-bearing.
func closeAndDrainConnection(connection net.Conn, messageOut chan []byte, log Log) {
	if err := connection.Close(); err != nil {
		log.OnEvent(err.Error())
	}
	for range messageOut { //nolint:revive // discard until session disconnects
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
