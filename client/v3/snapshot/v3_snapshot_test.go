// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshot

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// fakeMaintenanceServer streams a fixed snapshot payload.
type fakeMaintenanceServer struct {
	pb.UnimplementedMaintenanceServer
	blob []byte
}

func (s *fakeMaintenanceServer) Snapshot(_ *pb.SnapshotRequest, stream pb.Maintenance_SnapshotServer) error {
	return stream.Send(&pb.SnapshotResponse{Blob: s.blob, Version: "3.7.0"})
}

// TestSaveWithVersionSyncsDirAfterRename verifies that SaveWithVersion syncs the
// directory holding dbPath once the downloaded snapshot has been renamed into
// place, so a crash after it returns cannot lose the saved file.
func TestSaveWithVersionSyncsDirAfterRename(t *testing.T) {
	addr, blob := startFakeSnapshotServer(t)
	dbPath := filepath.Join(t.TempDir(), "snapshot.db")

	var synced []string
	origFsyncDir := fsyncDir
	defer func() { fsyncDir = origFsyncDir }()
	fsyncDir = func(dir string) error {
		_, statErr := os.Stat(dbPath)
		require.NoErrorf(t, statErr, "directory synced before the snapshot was renamed to %s", dbPath)
		synced = append(synced, dir)
		return origFsyncDir(dir)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lg := zaptest.NewLogger(t)
	version, err := SaveWithVersion(ctx, lg, clientv3.Config{
		Endpoints:   []string{addr},
		DialTimeout: 5 * time.Second,
	}, dbPath)
	require.NoError(t, err)
	assert.Equal(t, "3.7.0", version)

	got, err := os.ReadFile(dbPath)
	require.NoError(t, err)
	assert.Equal(t, blob, got)
	assert.Equal(t, []string{filepath.Dir(dbPath)}, synced)
}

// TestSaveWithVersionReturnsDirSyncError verifies that a failed directory sync
// is reported instead of claiming the snapshot was saved.
func TestSaveWithVersionReturnsDirSyncError(t *testing.T) {
	addr, _ := startFakeSnapshotServer(t)
	dbPath := filepath.Join(t.TempDir(), "snapshot.db")

	origFsyncDir := fsyncDir
	defer func() { fsyncDir = origFsyncDir }()
	fsyncDir = func(string) error { return errors.New("injected fsync failure") }

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := SaveWithVersion(ctx, zaptest.NewLogger(t), clientv3.Config{
		Endpoints:   []string{addr},
		DialTimeout: 5 * time.Second,
	}, dbPath)
	require.ErrorContains(t, err, "injected fsync failure")
}

// startFakeSnapshotServer serves a valid snapshot payload and returns its
// address and the payload.
func startFakeSnapshotServer(t *testing.T) (string, []byte) {
	t.Helper()
	// A payload of 512 bytes plus a trailing sha256 digest passes hasChecksum.
	data := make([]byte, 512)
	digest := sha256.Sum256(data)
	blob := append(data, digest[:]...)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	pb.RegisterMaintenanceServer(srv, &fakeMaintenanceServer{blob: blob})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), blob
}
