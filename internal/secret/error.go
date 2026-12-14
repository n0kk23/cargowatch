package secret

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
)

type redactedError string

func (e redactedError) Error() string { return string(e) }

// RedactError keeps safe failure categories without exposing dependency messages.
func RedactError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
		return context.DeadlineExceeded
	case errors.Is(err, os.ErrPermission):
		return os.ErrPermission
	case errors.Is(err, os.ErrNotExist):
		return os.ErrNotExist
	case errors.Is(err, net.ErrClosed), errors.Is(err, sql.ErrConnDone), errors.Is(err, driver.ErrBadConn):
		return redactedError("connection closed")
	case errors.Is(err, syscall.ECONNREFUSED):
		return redactedError("connection refused")
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return redactedError("connection interrupted")
	}
	if safe, ok := errors.AsType[redactedError](err); ok {
		return safe
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return redactedError("TLS certificate verification failed")
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return redactedError("DNS lookup failed")
	}
	if failure, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err); ok {
		switch failure.SQLState() {
		case "28P01", "28000":
			return redactedError("database authentication failed")
		case "42501":
			return redactedError("database permission denied")
		case "42P01", "42703", "3F000":
			return redactedError("database schema does not match")
		case "53300":
			return redactedError("database connection limit exceeded")
		}
	}
	return redactedError(hidden)
}
