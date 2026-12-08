package secret

import "errors"

var errHidden = errors.New(hidden)

// RedactError discards dependency details that may contain revealed credentials.
func RedactError(err error) error {
	if err == nil {
		return nil
	}
	return errHidden
}
