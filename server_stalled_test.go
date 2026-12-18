// SPDX-License-Identifier: MIT

package mqtt

import (
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// disconnectStalled disconnects a client of the given protocol version that
// has stopped reading, and returns the client and how long that took. Nothing
// reads the other end of its pipe, so a publish to it is already stuck in its
// write and holds the client's lock.
func disconnectStalled(t *testing.T, s *Server, version byte) (*Client, time.Duration) {
	t.Helper()
	cl, r, _ := newTestClient()
	t.Cleanup(func() { _ = r.Close() })
	cl.Properties.ProtocolVersion = version
	go func() {
		_ = cl.WritePacket(*packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).Packet)
	}()
	require.Eventually(t, func() bool {
		if cl.TryLock() {
			cl.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond, "the publish is not stuck in its write")

	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.DisconnectClient(cl, packets.ErrSessionTakenOver)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("DisconnectClient still waits for a client that does not read")
	}
	return cl, time.Since(start)
}

// A client that no longer reads does not hold whoever disconnects it: a
// takeover answers the new connection only after it, and Close waits for it.
func TestDisconnectClientThatDoesNotRead(t *testing.T) {
	t.Run("v3 is closed at once", func(t *testing.T) {
		cl, took := disconnectStalled(t, newServer(), 4)
		require.True(t, cl.Closed())
		require.Less(t, took, disconnectWriteTimeout/2)
	})
	t.Run("v5 has a moment to take the packet", func(t *testing.T) {
		cl, took := disconnectStalled(t, newServer(), 5)
		require.True(t, cl.Closed())
		require.ErrorIs(t, cl.StopCause(), packets.ErrSessionTakenOver)
		require.GreaterOrEqual(t, took, disconnectWriteTimeout)
	})
}

// PassiveClientDisconnect leaves the close to a client that has been told to
// disconnect. A v3 client is told nothing, so it is closed all the same.
func TestDisconnectClientPassiveClosesV3(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.Compatibilities.PassiveClientDisconnect = true
	cl, r, _ := newTestClient()
	defer r.Close()
	cl.Properties.ProtocolVersion = 4
	require.ErrorIs(t, s.DisconnectClient(cl, packets.ErrSessionTakenOver), packets.ErrSessionTakenOver)
	require.True(t, cl.Closed())
}
