package dataplane

import (
	"context"
	"fmt"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type collectSnapshotsTask struct {
	scheduler                       tasks.Scheduler
	storage                         storage.Storage
	snapshotCollectionTimeout       time.Duration
	snapshotCollectionInflightLimit int
	state                           *protos.CollectSnapshotsTaskState
}

func (t *collectSnapshotsTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *collectSnapshotsTask) Load(_, state []byte) error {
	t.state = &protos.CollectSnapshotsTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *collectSnapshotsTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	selfTaskID := execCtx.GetTaskID()

	snapshotIDs := make(map[string]bool)
	for _, snapshot := range t.state.Snapshots {
		snapshotIDs[snapshot.SnapshotId] = true
	}

	var taskIDs []string
	taskIDToSnapshot := make(map[string]*storage_protos.DeletingSnapshotKey)

	for {
		deletingBefore := time.Now().Add(-t.snapshotCollectionTimeout)

		var snapshotsToScheduleDeletionFor []*storage_protos.DeletingSnapshotKey
		if len(taskIDs) == 0 {
			snapshotsToScheduleDeletionFor = t.state.Snapshots
		}

		inflightLimit := t.snapshotCollectionInflightLimit

		if len(t.state.Snapshots) < inflightLimit {
			snapshots, err := t.storage.GetSnapshotsToDelete(
				ctx,
				deletingBefore,
				inflightLimit,
			)
			if err != nil {
				return err
			}

			for _, snapshot := range snapshots {
				if !snapshotIDs[snapshot.SnapshotId] {
					snapshotIDs[snapshot.SnapshotId] = true
					t.state.Snapshots = append(t.state.Snapshots, snapshot)

					snapshotsToScheduleDeletionFor = append(
						snapshotsToScheduleDeletionFor,
						snapshot,
					)
				}
			}

			err = execCtx.SaveState(ctx)
			if err != nil {
				return err
			}
		}

		for _, snapshot := range snapshotsToScheduleDeletionFor {
			// It is necessary to include the DeletingAt timestamp in the idempotency key
			// to ensure that we do not schedule deletion for snapshots that were deleted
			// in old storage but still exist as "Deleting" in new storage.
			idempotencyKey := fmt.Sprintf(
				"%v_%v_%v",
				selfTaskID,
				snapshot.SnapshotId,
				snapshot.DeletingAt.AsTime().UnixMicro(),
			)

			taskID, err := t.scheduler.ScheduleTask(
				headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
				"dataplane.DeleteSnapshotData",
				"",
				&protos.DeleteSnapshotDataRequest{
					SnapshotId: snapshot.SnapshotId,
				},
			)
			if err != nil {
				return err
			}

			taskIDToSnapshot[taskID] = snapshot
			taskIDs = append(taskIDs, taskID)
		}

		if len(taskIDs) == 0 {
			// Nothing to collect.
			return errors.NewInterruptExecutionError()
		}

		finishedTaskIDs, err := t.scheduler.WaitAnyTasks(ctx, taskIDs)
		if err != nil {
			return err
		}

		deletedSnapshotIDs := make(map[string]bool)
		var deletedSnapshots []*storage_protos.DeletingSnapshotKey

		for _, taskID := range finishedTaskIDs {
			snapshot := taskIDToSnapshot[taskID]
			delete(taskIDToSnapshot, taskID)

			deletedSnapshotIDs[snapshot.SnapshotId] = true
			deletedSnapshots = append(deletedSnapshots, snapshot)
		}

		taskIDs = nil
		for taskID := range taskIDToSnapshot {
			taskIDs = append(taskIDs, taskID)
		}

		// We clear the deleting snapshots by ids and deleting_at,
		// because if the deletion was being executed (and persisted in the tasks state),
		// during the database switch within migration, we do not leave stale snapshot data.
		// e.g. snapshot X deleting_at T1 was being collected during database switch
		// A - source db, B - destination db.
		// (X, T2) is a snapshot copy in db B.
		// 1) (X, T1) saved to task state.
		// 2) (X, T1) is scheduled for data deletion in db A.
		// 3) dataplane db is switched to B, task is restarted with same id.
		// 4) (X, T1) is idempotently scheduled (we did not fetch (X, T2) due to inflight limit).
		// the scheduling returns finished for (X, T1), and we need to clear it from the deleting table.
		// If we clear without deleting_at key, the (X, T2) deletion will never occur.
		err = t.storage.ClearDeletingSnapshots(ctx, deletedSnapshots)
		if err != nil {
			return err
		}

		snapshots := t.state.Snapshots
		t.state.Snapshots = nil
		snapshotIDs = make(map[string]bool)

		for _, snapshot := range snapshots {
			if !deletedSnapshotIDs[snapshot.SnapshotId] {
				snapshotIDs[snapshot.SnapshotId] = true
				t.state.Snapshots = append(t.state.Snapshots, snapshot)
			}
		}

		err = execCtx.SaveState(ctx)
		if err != nil {
			return err
		}
	}
}

func (t *collectSnapshotsTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *collectSnapshotsTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *collectSnapshotsTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
