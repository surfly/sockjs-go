package sockjs

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// WebSocketReadBufSize is a parameter that is used for WebSocket Upgrader.
// https://github.com/gorilla/websocket/blob/master/server.go#L230
var WebSocketReadBufSize = 4096

// WebSocketWriteBufSize is a parameter that is used for WebSocket Upgrader
// https://github.com/gorilla/websocket/blob/master/server.go#L230
var WebSocketWriteBufSize = 4096

func (h *handler) sockjsWebsocket(rw http.ResponseWriter, req *http.Request) {
	var conn *websocket.Conn
	var err error
	if h.options.WebsocketUpgrader != nil {
		conn, err = h.options.WebsocketUpgrader.Upgrade(rw, req, nil)
	} else {
		// use default as before, so that those 2 buffer size variables are used as before
		conn, err = websocket.Upgrade(rw, req, nil, WebSocketReadBufSize, WebSocketWriteBufSize)
	}
	if _, ok := err.(websocket.HandshakeError); ok {
		http.Error(rw, `Can "Upgrade" only to "WebSocket".`, http.StatusBadRequest)
		return
	} else if err != nil {
		rw.WriteHeader(http.StatusInternalServerError)
		return
	}
	sessID, _ := h.parseSessionID(req.URL)
	sess := newSession(req, sessID, h.options.DisconnectDelay, h.options.HeartbeatDelay)
	receiver := newWsReceiver(conn, h.options.WebsocketWriteTimeout)
	sess.attachReceiver(receiver)
	if h.handlerFunc != nil {
		go h.handlerFunc(sess)
	}
	readCloseCh := make(chan struct{})
	go func() {
		for {
			d, tooLarge, err := readMessages(conn, h.options.WebsocketReadLimit)
			if err != nil {
				close(readCloseCh)
				return
			}
			if tooLarge {
				if h.options.WebsocketReadLimitExceeded != nil {
					h.options.WebsocketReadLimitExceeded(sess)
				}
				continue
			}
			sess.accept(d...)
		}
	}()

	select {
	case <-readCloseCh:
	case <-receiver.doneNotify():
	}
	sess.close()
	conn.Close()
}

// readMessages reads the next frame like conn.ReadJSON, but stops reading once a frame is over limit.
// The limit counts the bytes after permessage-deflate, because SetReadLimit counts them before, and a small
// compressed frame can unpack to gigabytes. The rest of a dropped frame is skipped by the next NextReader
// call without being unpacked.
func readMessages(conn *websocket.Conn, limit int64) (messages []string, tooLarge bool, err error) {
	_, r, err := conn.NextReader()
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 {
		err = json.NewDecoder(r).Decode(&messages)
		return messages, false, err
	}
	lr := &io.LimitedReader{R: r, N: limit + 1}
	err = json.NewDecoder(lr).Decode(&messages)
	if lr.N <= 0 {
		return nil, true, nil
	}
	return messages, false, err
}

type wsReceiver struct {
	conn         *websocket.Conn
	closeCh      chan struct{}
	writeTimeout time.Duration
}

func newWsReceiver(conn *websocket.Conn, writeTimeout time.Duration) *wsReceiver {
	return &wsReceiver{
		conn:         conn,
		closeCh:      make(chan struct{}),
		writeTimeout: writeTimeout,
	}
}

func (w *wsReceiver) sendBulk(messages ...string) {
	if len(messages) > 0 {
		w.sendFrame(fmt.Sprintf("a[%s]", strings.Join(transform(messages, quote), ",")))
	}
}

func (w *wsReceiver) sendFrame(frame string) {
	if w.writeTimeout != 0 {
		w.conn.SetWriteDeadline(time.Now().Add(w.writeTimeout))
	}
	if err := w.conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
		w.close()
	}
}

func (w *wsReceiver) close() {
	select {
	case <-w.closeCh: // already closed
	default:
		close(w.closeCh)
	}
}
func (w *wsReceiver) canSend() bool {
	select {
	case <-w.closeCh: // already closed
		return false
	default:
		return true
	}
}
func (w *wsReceiver) doneNotify() <-chan struct{}        { return w.closeCh }
func (w *wsReceiver) interruptedNotify() <-chan struct{} { return nil }
