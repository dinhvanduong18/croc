package message

import (
	"testing"

	"github.com/schollz/croc/v11/src/crypt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMultipathControlMessageRoundTrip(t *testing.T) {
	key, _, err := crypt.New([]byte("multipath-pass"), nil)
	require.NoError(t, err)

	offerPayload := []byte(`{"paths":[{"path_id":"p0","relay_addr":"127.0.0.1:9009","ports":["9010"],"connections":2}]}`)
	readyPayload := []byte(`{"paths":["p0","p1"]}`)
	dropPayload := []byte(`{"path_id":"p1","reason":"read failed"}`)

	cases := []Message{
		{Type: TypeMultipathOffer, Bytes: offerPayload},
		{Type: TypeMultipathReady, Bytes: readyPayload},
		{Type: TypeMultipathPathDrop, Bytes: dropPayload, Message: "p1"},
		{Type: TypeMultipathAck, Bytes: []byte(`{"offsets":[0,32768]}`)},
		{Type: TypeControlSync, Bytes: []byte(`{"active_paths":["p1","p2"],"file_index":0,"file_done":false}`)},
	}

	for _, want := range cases {
		encoded, err := Encode(key, want)
		require.NoError(t, err)
		got, err := Decode(key, encoded)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}
