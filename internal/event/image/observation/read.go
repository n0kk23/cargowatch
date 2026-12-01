package observation

import (
	"encoding/json"
	"io"
)

func Read(input io.Reader) (Input, error) {
	raw, err := io.ReadAll(input)
	if err != nil {
		return Input{}, err
	}
	var payload Input
	if err := json.Unmarshal(raw, &payload); err != nil {
		return Input{}, err
	}

	return payload, nil
}
