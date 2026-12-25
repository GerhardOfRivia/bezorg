package ftp

import (
	"errors"
	"net/textproto"
	"reflect"
	"unsafe"

	ftplib "github.com/jlaffaye/ftp"
)

// serverText returns the protocol reader jlaffaye/ftp already uses for this
// control connection. HASH has to share that reader; a second reader on the
// same socket would desynchronise the session.
func serverText(conn *ftplib.ServerConn) (*textproto.Conn, error) {
	if conn == nil {
		return nil, errors.New("ftp: no control connection")
	}
	field := reflect.ValueOf(conn).Elem().FieldByName("conn")
	if !field.IsValid() || field.Kind() != reflect.Pointer {
		return nil, errors.New("ftp: control stream unavailable")
	}
	text, _ := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface().(*textproto.Conn)
	if text == nil {
		return nil, errors.New("ftp: control stream unavailable")
	}
	return text, nil
}
