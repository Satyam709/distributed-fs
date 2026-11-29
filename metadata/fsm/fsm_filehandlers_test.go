package fsm

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// File Commands

func TestHandleCmdCreateFile(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandCreateFile
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:  "create new file with chunks",
			setup: func(m *MetadataFSM) {},
			req: CommandCreateFile{
				FileID:    "file-1",
				FileName:  "photos.tar",
				ChunkIDs:  []string{"ck-1", "ck-2"},
				FileSize:  2048,
				ChunkSize: 1024,
				Checksum:  []byte{0xAB, 0xCD},
				CreatedAt: now,
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, err := m.GetFile("file-1")
				require.NoError(t, err)
				assert.Equal(t, "photos.tar", f.Filename)
				assert.Equal(t, FileStatusCreating, f.Status)
				assert.Equal(t, uint64(2048), f.FileSize)
				assert.Len(t, f.ChunkIDs, 2)

				for i, cid := range []string{"ck-1", "ck-2"} {
					c, err := m.GetChunk(cid)
					require.NoError(t, err)
					assert.Equal(t, "file-1", c.FileID)
					assert.Equal(t, i, c.ChunkIndex)
					assert.Equal(t, ChunkStatusAllocated, c.Status)
				}
			},
		},
		{
			name: "reject duplicate file ID",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "old.txt", []string{"old-ck-1"})
			},
			req: CommandCreateFile{
				FileID:    "file-1",
				FileName:  "new.txt",
				ChunkIDs:  []string{"ck-new"},
				FileSize:  100,
				ChunkSize: 100,
			},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				// original file must be untouched
				f, _ := m.GetFile("file-1")
				assert.Equal(t, "old.txt", f.Filename)
			},
		},
		{
			name: "reject when chunk ID collides with existing registry",
			setup: func(m *MetadataFSM) {
				// pre-populate a chunk that conflicts
				m.chunkRegistry["ck-dup"] = &ChunkRecord{ChunkID: "ck-dup"}
			},
			req: CommandCreateFile{
				FileID:    "file-2",
				FileName:  "test.bin",
				ChunkIDs:  []string{"ck-dup"},
				FileSize:  50,
				ChunkSize: 50,
			},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				_, err := m.GetFile("file-2")
				assert.ErrorIs(t, err, ErrFileNotFound, "file must not be created on chunk collision")
			},
		},
		{
			name:  "create empty file with its single chunk",
			setup: func(m *MetadataFSM) {},
			req: CommandCreateFile{
				FileID:    "file-empty",
				FileName:  "empty.txt",
				ChunkIDs:  []string{"ck-empty"},
				FileSize:  0,
				ChunkSize: 1024,
				CreatedAt: now,
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, err := m.GetFile("file-empty")
				require.NoError(t, err)
				assert.Len(t, f.ChunkIDs, 1)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdCreateFile(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdCommitFile(t *testing.T) {
	checksum := []byte{0x01, 0x02}

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandCommitFile
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:       "file does not exist",
			setup:      func(m *MetadataFSM) {},
			req:        CommandCommitFile{FileID: "ghost", FileSize: 100, Checksum: checksum},
			wantErr:    true,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name: "filesize mismatch",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "f.bin", []string{})
			},
			req:     CommandCommitFile{FileID: "file-1", FileSize: 999, Checksum: checksum},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, _ := m.GetFile("file-1")
				assert.Equal(t, FileStatusCreating, f.Status, "status must not change on error")
			},
		},
		{
			name: "chunk not in complete status",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "f.bin", []string{"ck-1"})
				// chunk is still in Allocated status
			},
			req:     CommandCommitFile{FileID: "file-1", FileSize: 100, Checksum: checksum},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, _ := m.GetFile("file-1")
				assert.Equal(t, FileStatusCreating, f.Status)
			},
		},
		{
			name: "successful commit stores checksum",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "f.bin", []string{"ck-1", "ck-2"})
				m.chunkRegistry["ck-1"].Status = ChunkStatusComplete
				m.chunkRegistry["ck-2"].Status = ChunkStatusComplete
			},
			req:     CommandCommitFile{FileID: "file-1", FileSize: 100, Checksum: checksum},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, _ := m.GetFile("file-1")
				assert.Equal(t, FileStatusComplete, f.Status)
				assert.Equal(t, checksum, f.CheckSum,
					"CommitFile must store the provided checksum in FileRecord")
			},
		},
		{
			name: "commit with nil checksum still transitions status",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "f.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Status = ChunkStatusComplete
			},
			req:     CommandCommitFile{FileID: "file-1", FileSize: 100, Checksum: nil},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, _ := m.GetFile("file-1")
				assert.Equal(t, FileStatusComplete, f.Status)
				assert.Nil(t, f.CheckSum,
					"nil checksum should be stored as nil")
			},
		},
		{
			name: "commit file with zero chunks",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-e", "empty.bin", []string{})
				m.fileIndex["file-e"].FileSize = 0
			},
			req:     CommandCommitFile{FileID: "file-e", FileSize: 0, Checksum: checksum},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, _ := m.GetFile("file-e")
				assert.Equal(t, FileStatusComplete, f.Status)
				assert.Equal(t, checksum, f.CheckSum)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdCommitFile(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdDeleteFile(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandDeleteFile
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:       "delete non-existent file",
			setup:      func(m *MetadataFSM) {},
			req:        CommandDeleteFile{FileID: "ghost"},
			wantErr:    true,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name: "soft-delete existing file",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "doomed.txt", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Replicas = []string{"n1"}
			},
			req:     CommandDeleteFile{FileID: "file-1"},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				f, err := m.GetFile("file-1")
				require.NoError(t, err)
				assert.Equal(t, FileStatusDeleted, f.Status)
			},
		},
		{
			name: "file without replicas is purged",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "file-1", "doomed.txt", []string{"ck-1"})
			},
			req:     CommandDeleteFile{FileID: "file-1"},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				_, err := m.GetFile("file-1")
				assert.ErrorIs(t, err, ErrFileNotFound)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdDeleteFile(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

// Unique names, validation, paging

func createReq(id, name string, chunkIDs ...string) CommandCreateFile {
	return CommandCreateFile{
		FileID: id, FileName: name, ChunkIDs: chunkIDs,
		FileSize: uint64(len(chunkIDs)) * 4, ChunkSize: 4, CreatedAt: time.Now(),
	}
}

func TestCreateFile_RejectsDuplicateName(t *testing.T) {
	m := newTestFSM(t)
	require.NoError(t, m.handleCmdCreateFile(createReq("f1", "same.txt", "c1")))

	err := m.handleCmdCreateFile(createReq("f2", "same.txt", "c2"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "name already exists")
	assert.ErrorIs(t, err, ErrNameExists)

	_, err = m.GetFile("f2")
	assert.ErrorIs(t, err, ErrFileNotFound)
	_, err = m.GetChunk("c2")
	assert.ErrorIs(t, err, ErrChunkNotFound)
}

func TestCreateFile_NameReusableAfterDelete(t *testing.T) {
	m := newTestFSM(t)
	require.NoError(t, m.handleCmdCreateFile(createReq("f1", "same.txt", "c1")))
	require.NoError(t, m.handleCmdDeleteFile(CommandDeleteFile{FileID: "f1"}))

	_, err := m.GetFileByName("same.txt")
	assert.ErrorIs(t, err, ErrFileNotFound)

	require.NoError(t, m.handleCmdCreateFile(createReq("f2", "same.txt", "c2")))
	got, err := m.GetFileByName("same.txt")
	require.NoError(t, err)
	assert.Equal(t, "f2", got.FileID)

	// Deleting the old file again must not free the new owner's name.
	require.ErrorIs(t, m.handleCmdDeleteFile(CommandDeleteFile{FileID: "f1"}), ErrFileNotFound)
	got, err = m.GetFileByName("same.txt")
	require.NoError(t, err)
	assert.Equal(t, "f2", got.FileID)
}

func TestCreateFile_RejectsDuplicateChunkIDsInRequest(t *testing.T) {
	m := newTestFSM(t)
	err := m.handleCmdCreateFile(createReq("f1", "x", "x", "x"))
	require.ErrorIs(t, err, ErrDuplicateChunkID)
	_, err = m.GetFile("f1")
	assert.ErrorIs(t, err, ErrFileNotFound)
}

func TestCreateFile_RejectsChunkCountMismatch(t *testing.T) {
	m := newTestFSM(t)
	req := createReq("f1", "n", "c1", "c2")
	req.FileSize = 10
	req.ChunkSize = 4 // needs ceil(10/4) = 3 chunks
	require.ErrorIs(t, m.handleCmdCreateFile(req), ErrChunkCountMismatch)

	req.ChunkIDs = []string{"c1", "c2", "c3"}
	require.NoError(t, m.handleCmdCreateFile(req))

	// boundary: exact multiple
	req = createReq("f2", "n2", "d1", "d2")
	req.FileSize = 8
	require.NoError(t, m.handleCmdCreateFile(req))

	// empty file needs exactly one chunk
	req = createReq("f3", "empty")
	req.FileSize = 0
	req.ChunkIDs = nil
	require.ErrorIs(t, m.handleCmdCreateFile(req), ErrChunkCountMismatch)
	req.ChunkIDs = []string{"e1", "e2"}
	require.ErrorIs(t, m.handleCmdCreateFile(req), ErrChunkCountMismatch)
	req.ChunkIDs = []string{"e1"}
	require.NoError(t, m.handleCmdCreateFile(req))

	// chunk size must be positive
	req = createReq("f4", "nocs", "z1")
	req.ChunkSize = 0
	require.ErrorIs(t, m.handleCmdCreateFile(req), ErrInvalidChunkSize)
}

func TestCommitFile_DeletedNotFound(t *testing.T) {
	m := newTestFSM(t)
	seedFile(t, m, "f1", "a", []string{"c1"})
	m.chunkRegistry["c1"].Status = ChunkStatusComplete
	m.chunkRegistry["c1"].Replicas = []string{"n1"} // keeps the deleted record around
	require.NoError(t, m.handleCmdDeleteFile(CommandDeleteFile{FileID: "f1"}))

	err := m.handleCmdCommitFile(CommandCommitFile{FileID: "f1", FileSize: 100})
	require.ErrorIs(t, err, ErrFileNotFound)
	f, _ := m.GetFile("f1")
	assert.Equal(t, FileStatusDeleted, f.Status)
}

func TestCommitFile_IdempotentWhenComplete(t *testing.T) {
	m := newTestFSM(t)
	seedFile(t, m, "f1", "a", []string{"c1"})
	m.chunkRegistry["c1"].Status = ChunkStatusComplete
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	req := CommandCommitFile{FileID: "f1", FileSize: 100, Checksum: []byte{9}, UpdatedAt: t1}
	require.NoError(t, m.handleCmdCommitFile(req))

	// Retries with the same contents succeed without touching the record.
	retry := req
	retry.UpdatedAt = t1.Add(time.Hour)
	require.NoError(t, m.handleCmdCommitFile(retry))
	retry.Checksum = nil // a retry that omits the checksum still matches
	require.NoError(t, m.handleCmdCommitFile(retry))
	f, _ := m.GetFile("f1")
	assert.Equal(t, []byte{9}, f.CheckSum)
	assert.True(t, t1.Equal(f.UpdatedAt))

	// A commit with different contents conflicts.
	conflict := req
	conflict.Checksum = []byte{8}
	require.ErrorIs(t, m.handleCmdCommitFile(conflict), ErrCommitConflict)
	conflict = req
	conflict.FileSize = 101
	require.ErrorIs(t, m.handleCmdCommitFile(conflict), ErrCommitConflict)
}

func TestFileTimestamps_SetOnCommitAndDelete(t *testing.T) {
	m := newTestFSM(t)
	seedFile(t, m, "f1", "a", []string{"c1"})
	m.chunkRegistry["c1"].Status = ChunkStatusComplete
	m.chunkRegistry["c1"].Replicas = []string{"n1"} // keeps the deleted record around
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	require.NoError(t, m.handleCmdCommitFile(CommandCommitFile{FileID: "f1", FileSize: 100, UpdatedAt: t1}))
	f, _ := m.GetFile("f1")
	assert.True(t, t1.Equal(f.UpdatedAt))

	require.NoError(t, m.handleCmdDeleteFile(CommandDeleteFile{FileID: "f1", UpdatedAt: t2}))
	f, _ = m.GetFile("f1")
	assert.True(t, t2.Equal(f.UpdatedAt))
}

func TestListFilesPage(t *testing.T) {
	m := newTestFSM(t)
	for _, n := range []string{"b1", "a2", "a1"} {
		seedFile(t, m, "id-"+n, n, []string{"ck-" + n})
		m.fileIndex["id-"+n].Status = FileStatusComplete
	}

	page, next := m.ListFilesPage("a", "", 1, FileStatusComplete)
	require.Len(t, page, 1)
	assert.Equal(t, "a1", page[0].Filename)
	assert.Equal(t, "a1", next)

	page, next = m.ListFilesPage("a", next, 1, FileStatusComplete)
	require.Len(t, page, 1)
	assert.Equal(t, "a2", page[0].Filename)
	assert.Equal(t, "", next)

	page, next = m.ListFilesPage("", "", 0, FileStatusComplete)
	assert.Len(t, page, 3)
	assert.Equal(t, "", next)

	// status filter
	m.fileIndex["id-a1"].Status = FileStatusCreating
	page, _ = m.ListFilesPage("a", "", 10, FileStatusComplete)
	require.Len(t, page, 1)
	assert.Equal(t, "a2", page[0].Filename)
}

func TestNameIndex_RebuiltOnRestore(t *testing.T) {
	m := newTestFSM(t)
	require.NoError(t, m.handleCmdCreateFile(createReq("f1", "keep", "c1")))
	require.NoError(t, m.handleCmdCreateFile(createReq("f2", "gone", "c2")))
	require.NoError(t, m.handleCmdDeleteFile(CommandDeleteFile{FileID: "f2"}))

	data := snapshotAndPersist(t, m)

	m2 := newTestFSM(t)
	require.NoError(t, m2.Restore(io.NopCloser(bytes.NewReader(data))))
	got, err := m2.GetFileByName("keep")
	require.NoError(t, err)
	assert.Equal(t, "f1", got.FileID)
	_, err = m2.GetFileByName("gone")
	assert.ErrorIs(t, err, ErrFileNotFound)
	require.Error(t, m2.handleCmdCreateFile(createReq("f3", "keep", "c3")))
	require.NoError(t, m2.handleCmdCreateFile(createReq("f4", "gone", "c4")))
}
