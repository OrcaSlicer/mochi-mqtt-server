// SPDX-License-Identifier: MIT

package mqtt

import (
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// newStalledClient returns a client of the given protocol version that has
// stopped reading. Nothing reads the other end of its pipe, so a publish to it
// is already stuck in its write and holds the client's lock.
func newStalledClient(t *testing.T, version byte) *Client {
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
	return cl
}

// tookWithoutHanging returns how long fn took, and fails the test if it has
// not returned after 10 s.
func tookWithoutHanging(t *testing.T, fn func()) time.Duration {
	t.Helper()
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("still waiting for a client that does not read")
	}
	return time.Since(start)
}

// A client that no longer reads does not hold whoever disconnects it: a
// takeover answers the new connection only after it, and Close waits for it.
func TestDisconnectClientThatDoesNotRead(t *testing.T) {
	t.Run("v3 is closed at once", func(t *testing.T) {
		s, cl := newServer(), newStalledClient(t, 4)
		took := tookWithoutHanging(t, func() { _ = s.DisconnectClient(cl, packets.ErrSessionTakenOver) })
		require.True(t, cl.Closed())
		require.Less(t, took, disconnectWriteTimeout/2)
	})
	t.Run("v5 has a moment to take the packet", func(t *testing.T) {
		s, cl := newServer(), newStalledClient(t, 5)
		took := tookWithoutHanging(t, func() { _ = s.DisconnectClient(cl, packets.ErrSessionTakenOver) })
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

// A publish at QoS 1 or 2 needs a packet id of each subscriber. One that no
// longer reads does not hold the publisher, nor the other subscribers with it.
func TestPublishToClientThatDoesNotRead(t *testing.T) {
	s, cl := newServer(), newStalledClient(t, 4)
	pk := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet
	var err error
	tookWithoutHanging(t, func() {
		_, err = s.publishToClient(cl, packets.Subscription{Filter: pk.TopicName, Qos: 1}, pk)
	})
	require.NoError(t, err)
	require.False(t, cl.Closed())
}
