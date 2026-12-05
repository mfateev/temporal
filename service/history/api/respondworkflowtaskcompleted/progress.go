package respondworkflowtaskcompleted

import (
	"context"
	"errors"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type progressMutableState interface {
	SetWorkflowTaskEventTime(*time.Time)
	FlushBufferedEvents()
	AddWorkflowTaskWorkerEvent(*historypb.HistoryEvent, string) (*historypb.HistoryEvent, error)
	AdoptPendingActivity(int64, *workflowservice.PendingActivityHandoff, time.Time, string, *clockspb.VectorClock) error
}

// CommitWorkflowProgress records an activity result and the commands it caused without a Workflow Task.
func (handler *WorkflowTaskCompletedHandler) CommitWorkflowProgress(
	ctx context.Context,
	req *historyservice.CommitWorkflowProgressRequest,
) (*historyservice.CommitWorkflowProgressResponse, error) {
	request := req.GetCommitRequest()
	if request == nil {
		return nil, serviceerror.NewInvalidArgument("invalid workflow progress request")
	}
	// Each page, intermediate or final, is bounded by the request size limit. The joined
	// batch is bounded by the completion buffer limits and the transaction size limit.
	if request.GetExpectedNextEventId() <= 0 || request.GetPageNumber() < 0 || proto.Size(request) > maxProgressRequestBytes {
		return nil, serviceerror.NewInvalidArgument("invalid workflow progress request")
	}
	paginated := request.GetIntermediatePage() || request.GetPageNumber() > 0
	if request.GetIntermediatePage() {
		if err := validateIntermediateProgressPage(request); err != nil {
			return nil, err
		}
	} else if request.GetActivityOutcome() == nil || request.GetTimeAnchorEventId() <= 0 ||
		len(request.GetItems()) > maxProgressItems {
		return nil, serviceerror.NewInvalidArgument("invalid workflow progress request")
	} else if request.GetPageNumber() == 0 {
		// A paginated final page is validated once its batch is joined.
		if err := validateProgressOffsets(request); err != nil {
			return nil, err
		}
	}
	token, err := handler.tokenSerializer.Deserialize(request.GetActivityTaskToken())
	if err != nil {
		return nil, consts.ErrDeserializingToken
	}
	namespaceEntry, err := api.GetActiveNamespace(handler.shardContext, namespace.ID(req.GetNamespaceId()), token.WorkflowId)
	if err != nil {
		return nil, err
	}
	nsName := namespaceEntry.Name().String()
	if request.GetNamespace() != nsName || token.GetNamespaceId() != req.GetNamespaceId() ||
		token.GetScheduledEventId() <= 0 || len(token.GetComponentRef()) > 0 {
		return nil, serviceerror.NewInvalidArgument("workflow progress activity token does not match request")
	}
	if handler.config.EnableWorkflowProgressCommit == nil || !handler.config.EnableWorkflowProgressCommit(nsName) {
		return nil, serviceerror.NewFailedPrecondition("workflow progress commits are disabled for this namespace")
	}
	if paginated && (handler.config.EnableWorkflowTaskCompletionPagination == nil ||
		!handler.config.EnableWorkflowTaskCompletionPagination(nsName)) {
		return nil, serviceerror.NewFailedPreconditionf(
			"workflow task completion pagination is disabled for this namespace %s", nsName)
	}
	if err := api.SetActivityTaskRunID(ctx, token, handler.workflowConsistencyChecker); err != nil {
		return nil, err
	}
	if request.GetIntermediatePage() {
		return handler.bufferWorkflowProgressPage(ctx, token, request)
	}

	var effects effect.Buffer
	var mutations []workflowTaskResponseMutation
	// releaseBuffer returns the merged pages' reservation in the pagination limiter. It
	// runs after the transaction is persisted (or failed), like the workflow task path.
	var releaseBuffer func()
	defer func() {
		if releaseBuffer != nil {
			releaseBuffer()
		}
	}()
	response := &historyservice.CommitWorkflowProgressResponse{}
	err = api.GetAndUpdateWorkflowWithNew(
		ctx,
		token.Clock,
		definition.NewWorkflowKey(token.NamespaceId, token.WorkflowId, token.RunId),
		func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			if request.GetPageNumber() > 0 {
				// Take the buffered pages before any other check, so a final page that
				// fails for any reason consumes the buffer and never leaves a stale one.
				buffered, release, err := lease.GetContext().GetMergedWorkflowProgressPages(
					token.GetScheduledEventId(), token.GetAttempt(), request)
				if err != nil {
					return nil, err
				}
				releaseBuffer = release
				// Join the batch in the request itself, so offsets, pending activity
				// positions and the item limit all see one stream.
				request.Items = append(buffered, request.GetItems()...)
				if len(request.GetItems()) > maxProgressItems {
					return nil, serviceerror.NewInvalidArgumentf(
						"workflow progress batch has %d items, more than the limit of %d", len(request.GetItems()), maxProgressItems)
				}
				if err := validateProgressOffsets(request); err != nil {
					return nil, err
				}
			}
			ms := lease.GetMutableState()
			if !ms.IsWorkflowExecutionRunning() {
				return nil, consts.ErrWorkflowCompleted
			}
			if ms.GetExecutionInfo().GetWorkflowHistoryFormat() != enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN {
				return nil, serviceerror.NewInvalidArgument("workflow progress requires event-driven history")
			}
			deployment := ms.GetEffectiveDeployment()
			options := request.GetDeploymentOptions()
			if ms.GetEffectiveVersioningBehavior() != enumspb.VERSIONING_BEHAVIOR_PINNED ||
				options.GetWorkerVersioningMode() != enumspb.WORKER_VERSIONING_MODE_VERSIONED ||
				deployment == nil || deployment.GetSeriesName() != options.GetDeploymentName() ||
				deployment.GetBuildId() != options.GetBuildId() {
				return nil, serviceerror.NewInvalidArgument("workflow progress worker is outside the pinned deployment")
			}
			if ms.GetNextEventID() != request.GetExpectedNextEventId() || ms.HasPendingWorkflowTask() || ms.HasBufferedEvents() ||
				lease.GetContext().UpdateRegistry(ctx).HasOutgoingMessages(false) {
				return nil, serviceerror.NewAborted("workflow history advanced before progress commit")
			}
			info := ms.GetExecutionInfo()
			anchor := info.GetWorkflowProgressTimeAnchor().AsTime()
			if info.GetLastCompletedWorkflowTaskStartedEventId() != request.GetTimeAnchorEventId() || anchor.IsZero() {
				return nil, serviceerror.NewAborted("workflow progress time anchor changed")
			}
			ai, ok := ms.GetActivityInfo(token.GetScheduledEventId())
			if !ok || api.IsActivityTaskNotFoundForToken(token, ai, nil) {
				return nil, consts.ErrActivityTaskNotFound
			}
			workerState, ok := ms.(progressMutableState)
			if !ok {
				return nil, serviceerror.NewInternal("mutable state cannot append workflow progress")
			}
			defer workerState.SetWorkflowTaskEventTime(nil)
			resultTime := anchor.Add(request.GetActivityCompletedOffset().AsDuration())
			workerState.SetWorkflowTaskEventTime(&resultTime)
			completed, err := ms.AddActivityTaskCompletedEvent(token.GetScheduledEventId(), ai.StartedEventId,
				&workflowservice.RespondActivityTaskCompletedRequest{
					Result: request.GetCompletedResult(), Identity: request.GetIdentity(), WorkerVersion: request.GetWorkerVersionStamp(),
				})
			if err != nil {
				return nil, err
			}
			completed.WorkflowProgressMetadata = request.GetSdkMetadata()
			// Activity completion is normally buffered until a new Workflow Task. A
			// progress batch must record it before the commands it produced.
			workerState.FlushBufferedEvents()
			watermark := completed.GetEventId()
			generatedIDs := make(map[int64]int64, len(request.GetItems()))
			pendingIDs := make(map[string]struct{}, len(request.GetPendingActivities()))
			pendingPositions := make(map[int64]struct{}, len(request.GetPendingActivities()))
			for _, pending := range request.GetPendingActivities() {
				position := pending.GetScheduledCommandPosition()
				if position <= 0 || position > int64(len(request.GetItems())) {
					return nil, serviceerror.NewInvalidArgument("pending activity references an invalid command position")
				}
				if _, duplicate := pendingPositions[position]; duplicate {
					return nil, serviceerror.NewInvalidArgument("duplicate pending activity handoff")
				}
				pendingPositions[position] = struct{}{}
				command := request.GetItems()[position-1].GetCommand()
				if command == nil || command.GetCommandType() != enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK {
					return nil, serviceerror.NewInvalidArgument("pending activity must reference a schedule command")
				}
				pendingIDs[command.GetScheduleActivityTaskCommandAttributes().GetActivityId()] = struct{}{}
			}
			checker := newWorkflowSizeChecker(workflowSizeLimits{
				blobSizeLimitWarn:         handler.config.BlobSizeLimitWarn(namespaceEntry.Name().String()),
				blobSizeLimitError:        handler.config.BlobSizeLimitError(namespaceEntry.Name().String()),
				numPendingActivitiesLimit: handler.config.NumPendingActivitiesLimit(namespaceEntry.Name().String()),
			}, ms, handler.searchAttributesValidator, handler.metricsHandler, handler.throttledLogger)
			commandHandler := newWorkflowTaskCompletedHandler(
				request.GetIdentity(), "", 0, nil, ms, lease.GetContext().UpdateRegistry(ctx), &effects,
				handler.commandAttrValidator, checker, handler.logger, handler.namespaceRegistry,
				handler.metricsHandler, handler.config, handler.shardContext,
				handler.searchAttributesMapperProvider, false, handler.commandHandlerRegistry,
				handler.chasmWorkflowRegistry, handler.matchingClient, handler.versionCache,
			)
			commandHandler.localActivityIDs = pendingIDs
			for i, item := range request.GetItems() {
				position := int64(i + 1)
				itemTime := anchor.Add(item.GetElapsedSinceAnchor().AsDuration())
				workerState.SetWorkflowTaskEventTime(&itemTime)
				if command := item.GetCommand(); command != nil {
					if !progressCommandAllowed(command) {
						return nil, serviceerror.NewInvalidArgument("command is unsupported in workflow progress")
					}
					result, err := commandHandler.handleCommand(ctx, command, nil)
					if err != nil {
						return nil, err
					}
					if commandHandler.stopProcessing || result == nil || result.historyEvent == nil {
						return nil, serviceerror.NewInvalidArgument("command could not be applied to workflow progress")
					}
					if commandHandler.newMutableState != nil {
						return nil, serviceerror.NewInvalidArgument("workflow progress cannot start a new run")
					}
					result.historyEvent.LastProcessedEventId = watermark
					generatedIDs[position] = result.historyEvent.GetEventId()
					if result.workflowTaskResponseMutation != nil {
						mutations = append(mutations, result.workflowTaskResponseMutation)
					}
					continue
				}
				input := item.GetEvent()
				if input == nil || input.GetEventId() != position {
					return nil, serviceerror.NewInvalidArgument("invalid local result position")
				}
				resolved := proto.Clone(input).(*historypb.HistoryEvent)
				if err := resolveWorkerEventReferences(resolved, generatedIDs); err != nil {
					return nil, err
				}
				if attrs := resolved.GetActivityTaskCompletedEventAttributes(); attrs != nil {
					if err := checker.checkIfPayloadSizeExceedsLimit(
						metrics.EventTypeTag(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED.String()),
						attrs.GetResult().Size(), "ActivityTaskCompletedEventAttributes.Result exceeds size limit.",
					); err != nil {
						return nil, serviceerror.NewInvalidArgument(err.Error())
					}
				}
				recorded, err := workerState.AddWorkflowTaskWorkerEvent(resolved, request.GetIdentity())
				if err != nil {
					return nil, err
				}
				generatedIDs[position] = recorded.GetEventId()
				switch recorded.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
					enumspb.EVENT_TYPE_TIMER_FIRED:
					recorded.WorkflowProgressMetadata = item.GetSdkMetadata()
					watermark = recorded.GetEventId()
				}
			}
			for _, pending := range request.GetPendingActivities() {
				id := generatedIDs[pending.GetScheduledCommandPosition()]
				if id == 0 {
					return nil, serviceerror.NewInvalidArgument("pending activity schedule did not create a history event")
				}
				var startedClock *clockspb.VectorClock
				if pending.GetRunningLocally() {
					startedClock, err = handler.shardContext.NewVectorClock()
					if err != nil {
						return nil, err
					}
				}
				if err := workerState.AdoptPendingActivity(id, pending, anchor, request.GetIdentity(), startedClock); err != nil {
					return nil, err
				}
				if pending.GetRunningLocally() {
					activityInfo, _ := ms.GetActivityInfo(id)
					attr := request.GetItems()[pending.GetScheduledCommandPosition()-1].GetCommand().GetScheduleActivityTaskCommandAttributes()
					mutation, err := commandHandler.handlePostCommandEagerExecuteActivity(attr, activityInfo, true)
					if err != nil {
						return nil, err
					}
					mutations = append(mutations, mutation)
				}
			}
			if err := commandHandler.flushWorkerCommandsTasks(); err != nil {
				return nil, err
			}
			return &api.UpdateWorkflowAction{AbortUpdates: !ms.IsWorkflowExecutionRunning()}, nil
		}, nil, handler.shardContext, handler.workflowConsistencyChecker,
	)
	if err != nil {
		effects.Cancel(ctx)
		return nil, err
	}
	effects.Apply(ctx)
	taskResponse := &historyservice.RespondWorkflowTaskCompletedResponse{}
	for _, mutation := range mutations {
		if err := mutation(taskResponse); err != nil {
			return nil, err
		}
	}
	response.ActivityTasks = taskResponse.GetActivityTasks()
	return response, nil
}

func progressCommandAllowed(command *commandpb.Command) bool {
	switch command.GetCommandType() {
	case enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		enumspb.COMMAND_TYPE_START_TIMER,
		enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
		enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION:
		return true
	default:
		return false
	}
}

func validateProgressOffsets(request *workflowservice.CommitWorkflowProgressRequest) error {
	elapsed := request.GetElapsedSinceAnchorAtSend()
	completed := request.GetActivityCompletedOffset()
	valid := func(offset *durationpb.Duration) bool {
		return offset != nil && offset.CheckValid() == nil && offset.AsDuration() >= 0 &&
			elapsed != nil && elapsed.CheckValid() == nil && offset.AsDuration() <= elapsed.AsDuration()
	}
	if !valid(completed) {
		return serviceerror.NewInvalidArgument("invalid initiating activity completion offset")
	}
	previous := completed.AsDuration()
	visible := previous
	for _, item := range request.GetItems() {
		if !valid(item.GetElapsedSinceAnchor()) {
			return serviceerror.NewInvalidArgument("invalid workflow progress item offset")
		}
		offset := item.GetElapsedSinceAnchor().AsDuration()
		if offset < previous || item.GetCommand() != nil && offset != visible {
			return serviceerror.NewInvalidArgument("workflow progress offsets must follow activation order")
		}
		previous = offset
		if item.GetEvent() != nil {
			switch item.GetEvent().GetEventType() {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_TIMER_FIRED:
				visible = offset
			}
		}
	}
	for _, pending := range request.GetPendingActivities() {
		position := pending.GetScheduledCommandPosition()
		if position <= 0 || position > int64(len(request.GetItems())) {
			return serviceerror.NewInvalidArgument("pending activity references an invalid command position")
		}
		schedule := request.GetItems()[position-1]
		if schedule.GetCommand().GetCommandType() != enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK {
			return serviceerror.NewInvalidArgument("pending activity must reference a schedule command")
		}
		scheduledAt := schedule.GetElapsedSinceAnchor().AsDuration()
		for _, offset := range []*durationpb.Duration{
			pending.GetStartedOffset(), pending.GetLastAttemptCompleteOffset(),
			pending.GetLastHeartbeatUpdateOffset(),
		} {
			if offset != nil && (!valid(offset) || offset.AsDuration() < scheduledAt) {
				return serviceerror.NewInvalidArgument("pending activity offset is outside the progress batch")
			}
		}
		if next := pending.GetNextAttemptScheduleOffset(); next != nil {
			if err := next.CheckValid(); err != nil || next.AsDuration() < scheduledAt ||
				pending.GetLastAttemptCompleteOffset() != nil && next.AsDuration() < pending.GetLastAttemptCompleteOffset().AsDuration() {
				return serviceerror.NewInvalidArgument("pending activity next attempt precedes its previous attempt")
			}
		}
	}
	return nil
}

const (
	// maxProgressRequestBytes bounds every CommitWorkflowProgress request, including
	// each page of a paginated one.
	maxProgressRequestBytes = 4 << 20
	// maxProgressItems bounds the items of a progress batch, after the pages of a
	// paginated one are joined.
	maxProgressItems = 1024
)

// validateIntermediateProgressPage checks that an intermediate progress page carries
// only namespace, activity_task_token, identity, resource_id, expected_next_event_id
// and items. Every other field belongs to the final page.
func validateIntermediateProgressPage(request *workflowservice.CommitWorkflowProgressRequest) error {
	if len(request.GetItems()) == 0 || len(request.GetItems()) > maxProgressItems {
		return serviceerror.NewInvalidArgument("invalid intermediate workflow progress page")
	}
	if request.GetActivityOutcome() != nil || request.GetTimeAnchorEventId() != 0 ||
		request.GetActivityCompletedOffset() != nil || len(request.GetPendingActivities()) > 0 ||
		request.GetElapsedSinceAnchorAtSend() != nil || request.GetSdkMetadata() != nil ||
		request.GetDeploymentOptions() != nil || request.GetWorkerVersionStamp() != nil {
		return serviceerror.NewInvalidArgument(
			"intermediate workflow progress page may only carry items; completion fields belong to the final page")
	}
	return nil
}

// bufferWorkflowProgressPage validates an intermediate progress page against the
// workflow and buffers its items on the cached workflow context. Nothing is committed.
func (handler *WorkflowTaskCompletedHandler) bufferWorkflowProgressPage(
	ctx context.Context,
	token *tokenspb.Task,
	request *workflowservice.CommitWorkflowProgressRequest,
) (*historyservice.CommitWorkflowProgressResponse, error) {
	err := api.GetAndUpdateWorkflowWithNew(
		ctx,
		token.Clock,
		definition.NewWorkflowKey(token.NamespaceId, token.WorkflowId, token.RunId),
		func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			ms := lease.GetMutableState()
			if !ms.IsWorkflowExecutionRunning() {
				return nil, consts.ErrWorkflowCompleted
			}
			if ms.GetExecutionInfo().GetWorkflowHistoryFormat() != enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN {
				return nil, serviceerror.NewInvalidArgument("workflow progress requires event-driven history")
			}
			// The final page would fail these checks, so don't buffer pages that can
			// never be committed.
			if ms.GetNextEventID() != request.GetExpectedNextEventId() || ms.HasPendingWorkflowTask() || ms.HasBufferedEvents() {
				return nil, serviceerror.NewAborted("workflow history advanced before progress commit")
			}
			ai, ok := ms.GetActivityInfo(token.GetScheduledEventId())
			if !ok || api.IsActivityTaskNotFoundForToken(token, ai, nil) {
				return nil, consts.ErrActivityTaskNotFound
			}
			err := lease.GetContext().AppendWorkflowProgressPage(token.GetScheduledEventId(), token.GetAttempt(), request)
			if errors.Is(err, workflow.ErrTaskCompletionBufferSizeExceeded) {
				// Unlike a workflow task there is nothing to fail: the batch can never be
				// committed through pagination, so reject it.
				return nil, serviceerror.NewInvalidArgument(
					"workflow progress exceeds the workflow task completion buffer size limit")
			}
			if err != nil {
				return nil, err
			}
			return &api.UpdateWorkflowAction{Noop: true}, nil
		}, nil, handler.shardContext, handler.workflowConsistencyChecker,
	)
	if err != nil {
		return nil, err
	}
	return &historyservice.CommitWorkflowProgressResponse{}, nil
}
