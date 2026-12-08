package secret

import (
	"fmt"
	"io"
	"log/slog"
)

const hidden = "[Hidden]"

// Secret keeps a credential redacted until a caller explicitly reveals it.
type Secret struct {
	// A pointer keeps fmt from rendering the string even through unexported fields.
	value *string
}

func New(value string) Secret {
	if value == "" {
		return Secret{}
	}
	return Secret{value: &value}
}

func (s Secret) Reveal() string {
	if s.value == nil {
		return ""
	}
	return *s.value
}

func (s Secret) IsEmpty() bool {
	return s.value == nil
}

func (Secret) String() string {
	return hidden
}

func (Secret) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, hidden)
}

func (Secret) LogValue() slog.Value {
	return slog.StringValue(hidden)
}

func (Secret) MarshalText() ([]byte, error) {
	return []byte(hidden), nil
}

func (s *Secret) UnmarshalText(data []byte) error {
	*s = New(string(data))
	return nil
}
