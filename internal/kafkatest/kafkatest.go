// Package kafkatest gives tests a real Kafka broker: Redpanda in Docker.
package kafkatest

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// New starts an empty Redpanda and returns its broker address.
func New(t *testing.T) string {
	t.Helper()
	// Kafka clients connect to the address the broker advertises, so the
	// host port must be known before the broker starts.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	addr := fmt.Sprintf("127.0.0.1:%d", port)

	c, err := testcontainers.GenericContainer(context.Background(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "redpandadata/redpanda:v24.3.1", // as in docker-compose.yml
			Cmd: []string{
				"redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "512M",
				"--kafka-addr", "0.0.0.0:9092", "--advertise-kafka-addr", addr,
			},
			ExposedPorts: []string{fmt.Sprintf("%s:9092/tcp", addr)},
			WaitingFor:   wait.ForLog("Successfully started Redpanda!").WithStartupTimeout(2 * time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	return addr
}
