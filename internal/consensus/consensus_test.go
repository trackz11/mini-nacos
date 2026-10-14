package consensus

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type demoPayload struct {
	ServiceName string `json:"serviceName"`
	Port        int    `json:"port"`
}

func TestNewCommandDecodeRoundTrip(t *testing.T) {
	in := demoPayload{ServiceName: "order-svc", Port: 8080}

	cmd, err := NewCommand(CmdRegister, in)
	require.NoError(t, err)
	assert.Equal(t, CmdRegister, cmd.Type)
	assert.JSONEq(t, `{"serviceName":"order-svc","port":8080}`, string(cmd.Payload))

	var out demoPayload
	require.NoError(t, DecodePayload(cmd, &out))
	assert.Equal(t, in, out)
}

func TestCommand_JSONShape(t *testing.T) {
	// WAL 行内嵌的 cmd 对象键名固定为 type/payload
	cmd, err := NewCommand(CmdDeregister, demoPayload{ServiceName: "s", Port: 1})
	require.NoError(t, err)

	b, err := json.Marshal(cmd)
	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"Deregister","payload":{"serviceName":"s","port":1}}`, string(b))
}

func TestNewCommand_NilPayload(t *testing.T) {
	cmd, err := NewCommand(CmdEvict, nil)
	require.NoError(t, err)
	assert.Equal(t, CmdEvict, cmd.Type)
	assert.Equal(t, json.RawMessage("null"), cmd.Payload)

	var out demoPayload
	require.NoError(t, DecodePayload(cmd, &out)) // null 解码为零值，不报错
	assert.Equal(t, demoPayload{}, out)
}

func TestNewCommand_UnmarshalablePayload(t *testing.T) {
	cmd, err := NewCommand(CmdRegister, make(chan int))
	assert.Error(t, err)
	assert.Equal(t, Command{}, cmd)
}

func TestDecodePayload_InvalidPayload(t *testing.T) {
	cmd := Command{Type: CmdRegister, Payload: json.RawMessage("{oops")}
	var out demoPayload
	err := DecodePayload(cmd, &out)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "Register")
}

func TestNotLeaderError(t *testing.T) {
	assert.Equal(t, "not leader", (&NotLeaderError{}).Error())
	assert.Equal(t, "not leader, leader addr: n2", (&NotLeaderError{Leader: "n2"}).Error())
}
