package respondworkflowtaskcompleted

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally/v4"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	querypb "go.temporal.io/api/query/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/protoutils"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/testing/updateutils"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type (
	WorkflowTaskCompletedHandlerSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions
		historyrequire.HistoryRequire
		updateutils.UpdateUtils

		controller         *gomock.Controller
		mockShard          *shard.ContextTest
		mockEventsCache    *events.MockCache
		mockExecutionMgr   *persistence.MockExecutionManager
		workflowCache      wcache.Cache
		mockNamespaceCache *namespace.MockRegistry

		logger log.Logger

		workflowTaskCompletedHandler *WorkflowTaskCompletedHandler
	}
)

func TestWorkflowTaskCompletedHandlerSuite(t *testing.T) {
	suite.Run(t, new(WorkflowTaskCompletedHandlerSuite))
}

func (s *WorkflowTaskCompletedHandlerSuite) SetupSubTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.HistoryRequire = historyrequire.New(s.T())
	s.UpdateUtils = updateutils.New(s.T())

	s.controller = gomock.NewController(s.T())
	config := tests.NewDynamicConfig()
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		config,
	)

	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)

	mockEngine := historyi.NewMockEngine(s.controller)
	mockEngine.EXPECT().NotifyNewHistoryEvent(gomock.Any()).AnyTimes()
	mockEngine.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockShard.SetEngineForTesting(mockEngine)

	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockExecutionMgr = s.mockShard.Resource.ExecutionMgr

	s.mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	mockClusterMetadata := s.mockShard.Resource.ClusterMetadata
	mockClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(nil).AnyTimes()

	s.mockEventsCache = s.mockShard.MockEventsCache
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.logger = s.mockShard.GetLogger()

	s.workflowCache = wcache.NewHostLevelCache(s.mockShard.GetConfig(), s.mockShard.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{})
	s.workflowTaskCompletedHandler = NewWorkflowTaskCompletedHandler(
		s.mockShard,
		tasktoken.NewSerializer(),
		events.NewNotifier(clock.NewRealTimeSource(), metrics.NoopMetricsHandler, func(namespace.ID, string) int32 { return 1 }),
		nil,
		nil,
		nil,
		nil,
		api.NewWorkflowConsistencyChecker(s.mockShard, s.workflowCache),
		nil,
		nil,
	)
}

func (s *WorkflowTaskCompletedHandlerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *WorkflowTaskCompletedHandlerSuite) TestUpdateWorkflow() {

	s.Run("Accept Complete", func() {
		s.testAcceptCompleteWithWorkerDeploymentMetrics(true)
	})

	s.Run("Accept Complete without build ID breakdown", func() {
		s.testAcceptCompleteWithWorkerDeploymentMetrics(false)
	})

	s.Run("Reject", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		// Use context with metadata support to verify SetContextMetadata is called
		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		// VERIFY: Context metadata set for readonly operation (no commands, only messages)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set for readonly operation")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set for readonly operation")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Heartbeat (empty completion)", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		_, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)

		// Use context with metadata support to verify SetContextMetadata is called
		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				// No Commands, no Messages - this is a workflow task heartbeat
				Identity: tv.Any().String(),
			},
		})
		s.NoError(err)

		// VERIFY: Context metadata set for heartbeat (no commands, no messages)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set for heartbeat")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set for heartbeat")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Write failed on normal task queue", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		writeErr := errors.New("write failed")
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, writeErr)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Commands:  s.UpdateAcceptCompleteCommands(tv),
				Messages:  s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.ErrorIs(err, writeErr)

		s.Nil(wfContext.(*workflow.ContextImpl).MutableState, "mutable state must be cleared")

		// VERIFY: Context metadata set even when write fails (transaction close is attempted)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when write fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when write fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Write failed on sticky task queue", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		writeErr := serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_STORAGE_LIMIT, "write failed")
		// First write of MS
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, writeErr)
		// Second write of MS to clear stickiness
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCompleteCommands(tv),
				Messages:         s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:         tv.Any().String(),
				StickyAttributes: tv.StickyExecutionAttributes(tv.Any().InfiniteTimeout().AsDuration()),
			},
		})
		s.ErrorIs(err, writeErr)

		s.Nil(wfContext.(*workflow.ContextImpl).MutableState, "mutable state must be cleared")

		// VERIFY: Context metadata set even when sticky write fails
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when sticky write fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when sticky write fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("GetHistory failed", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.mockNamespaceCache.EXPECT().GetNamespaceName(tv.NamespaceID()).Return(tv.NamespaceName(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		writtenHistoryCh := s.captureWrittenHistory(1)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		readHistoryErr := errors.New("get history failed")
		s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(nil, readHistoryErr)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:                  serializedTaskToken,
				Commands:                   s.UpdateAcceptCompleteCommands(tv),
				Messages:                   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:                   tv.Any().String(),
				ReturnNewWorkflowTask:      true,
				ForceCreateNewWorkflowTask: true,
			},
		})
		s.ErrorIs(err, readHistoryErr)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.ProtoEqual(payloads.EncodeString("success-result-of-"+tv.UpdateID()), updStatus.Outcome.GetSuccess())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled // Speculative WFT events are persisted on WFT completion.
  3 WorkflowTaskStarted // Speculative WFT events are persisted on WFT completion.
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted
  7 WorkflowTaskScheduled
  8 WorkflowTaskStarted`, <-writtenHistoryCh)

		// VERIFY: Context metadata set even when ReadHistoryBranch fails
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when ReadHistoryBranch fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when ReadHistoryBranch fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Discard speculative WFT with events", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		// Expect only 2 calls to UpdateWorkflowExecution: for timer started and timer fired events but not Update or WFT events.
		writtenHistoryCh := s.captureWrittenHistory(2)
		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		_, _, err = ms.AddTimerStartedEvent(
			1,
			&commandpb.StartTimerCommandAttributes{
				TimerId:            tv.TimerID(),
				StartToFireTimeout: tv.Any().InfiniteTimeout(),
			},
		)
		s.NoError(err)
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 TimerStarted
`, <-writtenHistoryCh)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
				Capabilities: &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{
					DiscardSpeculativeWorkflowTaskWithEvents: true,
				},
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		ms, err = wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		_, err = ms.AddTimerFiredEvent(tv.TimerID())
		s.NoError(err)
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  3 TimerFired // No WFT events in between 2 and 3.
`, <-writtenHistoryCh)

		// VERIFY: Context metadata set for discard speculative WFT case
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set when discarding speculative WFT")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set when discarding speculative WFT")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Do not discard speculative WFT with more than 10 events", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		// Expect 2 calls to UpdateWorkflowExecution: for timer started and WFT events.
		writtenHistoryCh := s.captureWrittenHistory(2)
		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		for i := range 11 {
			_, _, err = ms.AddTimerStartedEvent(
				1,
				&commandpb.StartTimerCommandAttributes{
					TimerId:            tv.WithTimerIDNumber(i).TimerID(),
					StartToFireTimeout: tv.Any().InfiniteTimeout(),
				},
			)
			s.NoError(err)
		}
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 TimerStarted
  3 TimerStarted
  4 TimerStarted
  5 TimerStarted
  6 TimerStarted
  7 TimerStarted
  8 TimerStarted
  9 TimerStarted
 10 TimerStarted
 11 TimerStarted
 12 TimerStarted
`, <-writtenHistoryCh)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
				Capabilities: &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{
					DiscardSpeculativeWorkflowTaskWithEvents: true,
				},
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		s.EqualHistoryEvents(`
 13 WorkflowTaskScheduled // WFT events were created even if it was a rejection (because number of events > 10).
 14 WorkflowTaskStarted
 15 WorkflowTaskCompleted
`, <-writtenHistoryCh)

		// VERIFY: Context metadata set when NOT discarding speculative WFT (>10 events)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set when keeping speculative WFT")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set when keeping speculative WFT")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) TestForceCreateNewWorkflowTaskOnPausedWorkflow() {
	s.Run("Returns error when workflow is paused and ForceCreateNewWorkflowTask is true", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext, serializedTaskToken := s.createPausedWorkflowWithWFT(tv)

		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		s.True(ms.IsWorkflowExecutionStatusPaused())

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:                  serializedTaskToken,
				Identity:                   tv.Any().String(),
				ForceCreateNewWorkflowTask: true,
			},
		})
		s.Error(err)
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.Contains(err.Error(), "Workflow is paused and force create new workflow task is not allowed")

		// VERIFY: Context metadata set even when paused workflow returns error
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even for paused workflow error")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even for paused workflow error")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) TestVersioningBehaviorNormalization() {
	for _, tc := range []struct {
		name              string
		behavior          enumspb.VersioningBehavior
		deployment        *deploymentpb.Deployment
		deploymentOptions *deploymentpb.WorkerDeploymentOptions
		expectedBehavior  enumspb.VersioningBehavior
	}{
		{
			name:              "unversioned pinned",
			behavior:          enumspb.VERSIONING_BEHAVIOR_PINNED,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:              "unversioned auto-upgrade",
			behavior:          enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:     "versioned pinned",
			behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
				DeploymentName:       "deployment",
				BuildId:              "build-id",
				WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
			},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
		},
		{
			name:             "missing deployment metadata",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:             "invalid legacy deployment",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:       &deploymentpb.Deployment{BuildId: "build-id"},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:             "valid legacy deployment",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:       &deploymentpb.Deployment{SeriesName: "deployment", BuildId: "build-id"},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
		},
		{
			name:              "unversioned takes precedence over legacy deployment",
			behavior:          enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:        &deploymentpb.Deployment{SeriesName: "deployment", BuildId: "build-id"},
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()

			_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
			writtenHistoryCh := s.captureWrittenHistory(1)

			_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:          serializedTaskToken,
					Identity:           tv.Any().String(),
					VersioningBehavior: tc.behavior,
					Deployment:         tc.deployment, //nolint:staticcheck // SA1019: worker versioning v0.30
					DeploymentOptions:  tc.deploymentOptions,
				},
			})
			s.Require().NoError(err)

			historyEvents := await.Rcv(s.T(), writtenHistoryCh)
			s.Require().Len(historyEvents, 1)
			s.Require().Equal(
				tc.expectedBehavior,
				historyEvents[0].GetWorkflowTaskCompletedEventAttributes().GetVersioningBehavior(),
			)
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) TestVersioningBehaviorWithoutWorkerVersioningModeIsRejected() {
	for _, tc := range []struct {
		name           string
		versioningMode enumspb.WorkerVersioningMode
	}{
		{name: "unspecified versioning mode"},
		{name: "unknown versioning mode", versioningMode: enumspb.WorkerVersioningMode(99)},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()

			_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
			_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:          serializedTaskToken,
					Identity:           tv.Any().String(),
					VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
					DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
						WorkerVersioningMode: tc.versioningMode,
					},
				},
			})
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) TestHandleBufferedQueries() {
	constructQueryResults := func(ids []string, resultSize int) map[string]*querypb.WorkflowQueryResult {
		results := make(map[string]*querypb.WorkflowQueryResult)
		for _, id := range ids {
			results[id] = &querypb.WorkflowQueryResult{
				ResultType: enumspb.QUERY_RESULT_TYPE_ANSWERED,
				Answer:     payloads.EncodeBytes(make([]byte, resultSize)),
			}
		}
		return results
	}

	constructQueryRegistry := func(numQueries int) historyi.QueryRegistry {
		queryRegistry := workflow.NewQueryRegistry()
		for range numQueries {
			queryRegistry.BufferQuery(&querypb.WorkflowQuery{})
		}
		return queryRegistry
	}

	assertQueryCounts := func(queryRegistry historyi.QueryRegistry, buffered, completed, unblocked, failed int) {
		s.Len(queryRegistry.GetBufferedIDs(), buffered)
		s.Len(queryRegistry.GetCompletedIDs(), completed)
		s.Len(queryRegistry.GetUnblockedIDs(), unblocked)
		s.Len(queryRegistry.GetFailedIDs(), failed)
	}

	setupBufferedQueriesMocks := func() (historyi.QueryRegistry, *historyi.MockMutableState) {
		queryRegistry := constructQueryRegistry(10)
		mockMutableState := historyi.NewMockMutableState(s.controller)
		mockMutableState.EXPECT().GetQueryRegistry().Return(queryRegistry)
		mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
			WorkflowId: tests.WorkflowID,
		}).AnyTimes()
		mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
			RunId: tests.RunID,
		}).AnyTimes()
		return queryRegistry, mockMutableState
	}

	s.Run("New WorkflowTask", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		queryResults := constructQueryResults(queryRegistry.GetBufferedIDs()[0:5], 10)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, true, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 5, 5, 0, 0)
	})

	s.Run("No New WorkflowTask", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		queryResults := constructQueryResults(queryRegistry.GetBufferedIDs()[0:5], 10)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, false, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 0, 5, 5, 0)
	})

	s.Run("Query Too Large", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		bufferedIDs := queryRegistry.GetBufferedIDs()
		queryResults := constructQueryResults(bufferedIDs[0:5], 10)
		largeQueryResults := constructQueryResults(bufferedIDs[5:10], 10*1024*1024)
		maps.Copy(queryResults, largeQueryResults)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, false, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 0, 5, 0, 5)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) testAcceptCompleteWithWorkerDeploymentMetrics(
	breakdownMetricsByBuildID bool,
) {
	s.workflowTaskCompletedHandler.config.BreakdownMetricsByBuildID =
		dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(breakdownMetricsByBuildID)

	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext := s.createStartedWorkflow(tv)
	writtenHistoryCh := s.captureWrittenHistory(1)

	_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)

	updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
	s.NotNil(upd)

	// Use context with metadata to verify it's set via transaction close
	ctx := contextutil.WithMetadataContext(context.Background())

	_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tv.NamespaceID().String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:         serializedTaskToken,
			Commands:          s.UpdateAcceptCompleteCommands(tv),
			Messages:          s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
			Identity:          tv.Any().String(),
			DeploymentOptions: tv.WorkerDeploymentOptions(true),
		},
	})
	s.NoError(err)

	updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
	s.NoError(err)
	s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
	s.ProtoEqual(payloads.EncodeString("success-result-of-"+tv.UpdateID()), updStatus.Outcome.GetSuccess())

	s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled // Speculative WFT events are persisted on WFT completion.
  3 WorkflowTaskStarted // Speculative WFT events are persisted on WFT completion.
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	s.requireCounterHasWorkerDeploymentTags(metrics.WorkflowTasksCompleted.Name(), tv, breakdownMetricsByBuildID)

	// VERIFY: Context metadata set via transaction close (normal case WITH commands)
	contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
	s.True(ok, "context workflow type MUST be set in normal case with commands")
	s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

	contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
	s.True(ok, "context task queue MUST be set in normal case with commands")
	s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
}

func (s *WorkflowTaskCompletedHandlerSuite) captureWrittenHistory(n int) <-chan []*historypb.HistoryEvent {
	writtenHistoryCh := make(chan []*historypb.HistoryEvent, n)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
		var wfEvents []*persistence.WorkflowEvents
		if len(request.UpdateWorkflowEvents) > 0 {
			wfEvents = request.UpdateWorkflowEvents
		} else {
			wfEvents = request.NewWorkflowEvents
		}

		var historyEvents []*historypb.HistoryEvent
		for _, uwe := range wfEvents {
			historyEvents = append(historyEvents, uwe.Events...)
		}
		writtenHistoryCh <- historyEvents
		return tests.UpdateWorkflowExecutionResponse, nil
	}).Times(n)

	return writtenHistoryCh
}

func (s *WorkflowTaskCompletedHandlerSuite) requireCounterHasWorkerDeploymentTags(
	metricName string,
	tv *testvars.TestVars,
	breakdownMetricsByBuildID bool,
) {
	expectedDeploymentName := ""
	expectedBuildID := ""
	if breakdownMetricsByBuildID {
		expectedDeploymentName = tv.DeploymentSeries()
		expectedBuildID = tv.BuildID()
	}

	counters := s.mockShard.Resource.MetricsScope.(tally.TestScope).Snapshot().Counters()
	for _, counter := range counters {
		if counter.Name() != "test."+metricName {
			continue
		}
		tags := counter.Tags()
		if tags["worker_deployment_name"] == expectedDeploymentName &&
			tags["worker_build_id"] == expectedBuildID {
			return
		}
	}
	s.Failf("metric not found", "%s does not have the expected Worker Deployment tags", metricName)
}

func (s *WorkflowTaskCompletedHandlerSuite) createStartedWorkflow(tv *testvars.TestVars) historyi.WorkflowContext {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:             1,
			NamespaceId:         tv.NamespaceID().String(),
			StartRequest:        startRequest,
			ParentExecutionInfo: nil,
		},
	)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(ctx, ms)}, nil
		}).AnyTimes()

	// Create WF context in the cache and load MS for it.
	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	return wfContext
}

func (s *WorkflowTaskCompletedHandlerSuite) createSentUpdate(tv *testvars.TestVars, wfContext historyi.WorkflowContext) (*protocolpb.Message, *update.Update, []byte) {
	ctx := context.Background()

	ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)

	// 1. Create speculative WFT for update.
	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.StickyTaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
	)
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	// 2. Create update.
	upd, alreadyExisted, err := wfContext.UpdateRegistry(ctx).FindOrCreate(ctx, tv.UpdateID())
	s.False(alreadyExisted)
	s.NoError(err)

	updReq := &updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: tv.UpdateID()},
		Input: &updatepb.Input{
			Name: tv.HandlerName(),
			Args: payloads.EncodeString("args-value-of-" + tv.UpdateID()),
		}}

	eventStore := workflow.WithEffects(effect.Immediate(ctx), ms)

	err = upd.Admit(updReq, eventStore)
	s.NoError(err)

	seqID := &protocolpb.Message_EventId{EventId: tv.Any().EventID()}
	msg := upd.Send(false, seqID)
	s.NotNil(msg)

	updRequestMsg := &protocolpb.Message{
		Id:                 tv.Any().String(),
		ProtocolInstanceId: tv.UpdateID(),
		SequencingId:       seqID,
		Body:               protoutils.MarshalAny(s.T(), updReq),
	}

	return updRequestMsg, upd, serializedTaskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) createPausedWorkflowWithWFT(tv *testvars.TestVars) (historyi.WorkflowContext, []byte) {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:             1,
			NamespaceId:         tv.NamespaceID().String(),
			StartRequest:        startRequest,
			ParentExecutionInfo: nil,
		},
	)

	// Complete the first workflow task to transition state to Running.
	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.TaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
	)
	_, _ = ms.AddWorkflowTaskCompletedEvent(wt, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity: tv.Any().String(),
	}, historyi.WorkflowTaskCompletionLimits{MaxResetPoints: 10, MaxSearchAttributeValueSize: 2048})

	// Add a speculative WFT before pausing.
	wt2, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt2.ScheduledEventID,
		tv.RunID(),
		tv.StickyTaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
	)
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt2.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	// Pause the workflow
	_, err = ms.AddWorkflowExecutionPausedEvent("test-identity", "test-reason", tv.Any().String())
	s.NoError(err)
	s.True(ms.IsWorkflowExecutionStatusPaused())
	ms.FlushBufferedEvents()

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil
		}).AnyTimes()

	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	return wfContext, serializedTaskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) TestCommandsAndEventsTimer() {
	s.Run("local timer and second workflow task", s.testCommandsAndEventsTimer)
}

func (s *WorkflowTaskCompletedHandlerSuite) TestHeartbeatCommitsMultipleLocalCycles() {
	s.Run("heartbeat replay log", s.testHeartbeatCommitsMultipleLocalCycles)
}

func (s *WorkflowTaskCompletedHandlerSuite) testHeartbeatCommitsMultipleLocalCycles() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext := s.createStartedWorkflow(tv)
	ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)
	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	_, _, err = ms.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID, tv.RunID(), tv.StickyTaskQueue(), tv.Any().String(),
		nil, nil, nil, false, nil, 0, "",
	)
	s.NoError(err)
	token := &tokenspb.Task{
		Attempt: 1, NamespaceId: tv.NamespaceID().String(), WorkflowId: tv.WorkflowID(),
		RunId: tv.RunID(), ScheduledEventId: wft.ScheduledEventID,
	}
	serializedToken, err := token.Marshal()
	s.NoError(err)
	writtenHistory := s.captureWrittenHistory(1)
	timerCommand := func(id string, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId: id, StartToFireTimeout: durationpb.New(time.Second),
				}},
			}},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	timerFired := func(position, started int64, id string) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
				EventId: position, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
				Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{
					TimerId: id, StartedEventId: started,
				}},
			}},
			ElapsedSinceTaskDelivery: durationpb.New(time.Duration(position/2) * time.Second),
		}
	}
	_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tv.NamespaceID().String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken: serializedToken, Identity: tv.Any().String(), ForceCreateNewWorkflowTask: true,
			WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
			ElapsedSinceTaskDeliveryAtSend: durationpb.New(2 * time.Second),
			CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{
				timerCommand("a", 0), timerFired(2, 1, "a"),
				timerCommand("b", time.Second), timerFired(4, 3, "b"), timerCommand("c", 2*time.Second),
			},
		},
	})
	s.NoError(err)
	history := <-writtenHistory
	s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 TimerStarted
  5 TimerFired
  6 TimerStarted
  7 TimerFired
  8 WorkflowTaskCompleted
  9 TimerStarted
  10 WorkflowTaskScheduled`, history)
	s.Equal(int64(4), history[3].GetTimerFiredEventAttributes().GetStartedEventId())
	s.Equal(int64(6), history[5].GetTimerFiredEventAttributes().GetStartedEventId())
}

func (s *WorkflowTaskCompletedHandlerSuite) testCommandsAndEventsTimer() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext := s.createStartedWorkflow(tv)
	ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)
	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	_, _, err = ms.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID, tv.RunID(), tv.StickyTaskQueue(), tv.Any().String(),
		nil, nil, nil, false, nil, 0, "",
	)
	s.NoError(err)
	token := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wft.ScheduledEventID,
	}
	serializedToken, err := token.Marshal()
	s.NoError(err)
	writtenHistory := s.captureWrittenHistory(1)
	commandItem := func(command *commandpb.Command, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: command},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	eventItem := func(position int64, eventType enumspb.EventType, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
				EventId: position, EventType: eventType,
			}},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	timerFired := eventItem(2, enumspb.EVENT_TYPE_TIMER_FIRED, time.Second)
	timerFired.GetEvent().Attributes = &historypb.HistoryEvent_TimerFiredEventAttributes{
		TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: "local-timer", StartedEventId: 1},
	}
	secondTimerFired := eventItem(4, enumspb.EVENT_TYPE_TIMER_FIRED, 2*time.Second)
	secondTimerFired.GetEvent().Attributes = &historypb.HistoryEvent_TimerFiredEventAttributes{
		TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: "second-local-timer", StartedEventId: 3},
	}

	_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tv.NamespaceID().String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:                      serializedToken,
			Identity:                       tv.Any().String(),
			MeteringMetadata:               &commonpb.MeteringMetadata{NonfirstLocalActivityExecutionAttempts: 2},
			WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
			ElapsedSinceTaskDeliveryAtSend: durationpb.New(2 * time.Second),
			CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{
				commandItem(&commandpb.Command{CommandType: enumspb.COMMAND_TYPE_START_TIMER,
					Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
						TimerId: "local-timer", StartToFireTimeout: durationpb.New(time.Second),
					}}}, 0),
				timerFired,
				commandItem(&commandpb.Command{CommandType: enumspb.COMMAND_TYPE_START_TIMER,
					Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
						TimerId: "second-local-timer", StartToFireTimeout: durationpb.New(time.Second),
					}}}, time.Second),
				secondTimerFired,
				commandItem(&commandpb.Command{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}, 2*time.Second),
			},
		},
	})
	s.NoError(err)
	history := <-writtenHistory
	s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 TimerStarted
  5 TimerFired
  6 TimerStarted
  7 TimerFired
  8 WorkflowTaskCompleted
  9 WorkflowExecutionCompleted`, history)
	s.Equal(uint32(2), history[6].GetWorkflowTaskCompletedEventAttributes().GetMeteringMetadata().GetNonfirstLocalActivityExecutionAttempts())
	s.Equal(history[1].GetEventTime().AsTime(), history[2].GetEventTime().AsTime())
	s.Equal(history[1].GetEventTime().AsTime().Add(time.Second), history[4].GetEventTime().AsTime())
	s.Equal(history[1].GetEventTime().AsTime().Add(2*time.Second), history[6].GetEventTime().AsTime())
}

func (s *WorkflowTaskCompletedHandlerSuite) TestCommandsAndEventsActivity() {
	s.Run("local activity and later command", s.testCommandsAndEventsActivity)
}

func (s *WorkflowTaskCompletedHandlerSuite) testCommandsAndEventsActivity() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext := s.createStartedWorkflow(tv)
	ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)
	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	_, _, err = ms.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID, tv.RunID(), tv.StickyTaskQueue(), tv.Any().String(),
		nil, nil, nil, false, nil, 0, "",
	)
	s.NoError(err)
	token := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wft.ScheduledEventID,
	}
	serializedToken, err := token.Marshal()
	s.NoError(err)
	writtenHistory := s.captureWrittenHistory(1)
	commandItem := func(command *commandpb.Command, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: command},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	eventItem := func(position int64, eventType enumspb.EventType, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
				EventId: position, EventType: eventType,
			}},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	activityStarted := eventItem(2, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, 0)
	activityStarted.GetEvent().Attributes = &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
		ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: 1},
	}
	activityCompleted := eventItem(3, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, time.Second)
	activityCompleted.GetEvent().Attributes = &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
		ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
			ScheduledEventId: 1, StartedEventId: 2, Result: payloads.EncodeString("locally completed"),
		},
	}
	_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tv.NamespaceID().String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:                      serializedToken,
			Identity:                       tv.Any().String(),
			WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
			ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
			CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{
				commandItem(&commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: "local-activity", ActivityType: &commonpb.ActivityType{Name: "activity"},
							TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Second),
						},
					}}, 0),
				activityStarted,
				activityCompleted,
				commandItem(&commandpb.Command{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}, time.Second),
			},
		},
	})
	s.NoError(err)
	s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 ActivityTaskScheduled
  5 ActivityTaskStarted
  6 ActivityTaskCompleted
  7 WorkflowTaskCompleted
  8 WorkflowExecutionCompleted`, <-writtenHistory)
}

func (s *WorkflowTaskCompletedHandlerSuite) TestCommandsAndEventsPendingLocalActivity() {
	for _, running := range []bool{false, true} {
		name := "idle retry"
		if running {
			name = "running retry"
		}
		s.Run(name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
			wfContext := s.createStartedWorkflow(tv)
			ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
			s.NoError(err)
			wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
			s.NoError(err)
			_, _, err = ms.AddWorkflowTaskStartedEvent(wft.ScheduledEventID, tv.RunID(), tv.StickyTaskQueue(),
				tv.Any().String(), nil, nil, nil, false, nil, 0, "")
			s.NoError(err)
			token, err := (&tokenspb.Task{Attempt: 1, NamespaceId: tv.NamespaceID().String(),
				WorkflowId: tv.WorkflowID(), RunId: tv.RunID(), ScheduledEventId: wft.ScheduledEventID}).Marshal()
			s.NoError(err)
			pending := &workflowservice.PendingActivityHandoff{
				ScheduledCommandPosition: 1, Attempt: 3,
				LastFailure:               &failurepb.Failure{Message: "second attempt failed"},
				LastAttemptCompleteOffset: durationpb.New(time.Second), RunningLocally: running,
				LastHeartbeatDetails:      payloads.EncodeString("progress"),
				LastHeartbeatUpdateOffset: durationpb.New(2 * time.Second),
			}
			if running {
				pending.StartedOffset = durationpb.New(2 * time.Second)
			} else {
				pending.NextAttemptScheduleOffset = durationpb.New(3 * time.Second)
			}
			writtenHistory := s.captureWrittenHistory(1)
			response, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken: token, Identity: "local-worker",
					WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
					ElapsedSinceTaskDeliveryAtSend: durationpb.New(2 * time.Second),
					CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
						ElapsedSinceTaskDelivery: durationpb.New(0),
						Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
							CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
							Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
								ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
									ActivityId: "local-activity", ActivityType: &commonpb.ActivityType{Name: "activity"},
									TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
									RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 5},
								},
							},
						}},
					}},
					PendingActivities: []*workflowservice.PendingActivityHandoff{pending},
				},
			})
			s.NoError(err)
			s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 ActivityTaskScheduled
  5 WorkflowTaskCompleted`, <-writtenHistory)
			ai, ok := ms.GetActivityInfo(4)
			s.True(ok)
			s.Equal(int32(3), ai.GetAttempt())
			s.Equal("second attempt failed", ai.GetRetryLastFailure().GetMessage())
			s.Equal(pending.GetLastHeartbeatDetails(), ai.GetLastHeartbeatDetails())
			if running {
				s.Equal(common.TransientEventID, ai.GetStartedEventId())
				s.NotEmpty(ai.GetRequestId())
				s.NotNil(ai.GetStartedClock())
				s.Len(response.GetActivityTasks(), 1)
				s.Equal("local-activity", response.GetActivityTasks()[0].GetActivityId())
				s.NotEmpty(response.GetActivityTasks()[0].GetTaskToken())
			} else {
				s.Equal(common.EmptyEventID, ai.GetStartedEventId())
				s.NotNil(ai.GetScheduledTime())
				s.Empty(response.GetActivityTasks())
			}
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) TestCommitWorkflowProgressActivityChain() {
	s.Run("A result schedules B without a workflow task", func() {
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(string) bool { return true }
		deploymentOptions := &deploymentpb.WorkerDeploymentOptions{
			DeploymentName: "progress", BuildId: "build-1",
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
		}
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		_, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
		command := func(id string) *commandpb.Command {
			return &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "activity"},
						TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
					},
				},
			}
		}
		firstHistory := s.captureWrittenHistory(1)
		first, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: taskToken, Identity: "local-worker",
				VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentOptions: deploymentOptions,
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
				CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: command("A")},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}},
				PendingActivities: []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
					StartedOffset: durationpb.New(0),
				}},
			},
		})
		s.NoError(err)
		s.EqualHistoryEvents(`
  4 ActivityTaskScheduled
  5 WorkflowTaskCompleted`, <-firstHistory)
		s.Len(first.GetActivityTasks(), 1)
		secondHistory := s.captureWrittenHistory(1)
		second, err := s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
			NamespaceId: tv.NamespaceID().String(),
			CommitRequest: &workflowservice.CommitWorkflowProgressRequest{
				Namespace: tv.Namespace().Name().String(), ActivityTaskToken: first.GetActivityTasks()[0].GetTaskToken(),
				Identity: "local-worker", ExpectedNextEventId: 6, TimeAnchorEventId: 3,
				DeploymentOptions:        deploymentOptions,
				ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")},
				ActivityCompletedOffset:  durationpb.New(2 * time.Second),
				ElapsedSinceAnchorAtSend: durationpb.New(3 * time.Second),
				Items: []*workflowservice.WorkflowProgressItem{{
					Value:              &workflowservice.WorkflowProgressItem_Command{Command: command("B")},
					ElapsedSinceAnchor: durationpb.New(2 * time.Second),
				}},
				PendingActivities: []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
					StartedOffset: durationpb.New(2 * time.Second),
				}},
			},
		})
		s.NoError(err)
		committed := <-secondHistory
		s.EqualHistoryEvents(`
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 ActivityTaskScheduled`, committed)
		s.Equal(int64(7), committed[2].GetLastProcessedEventId())
		s.Zero(committed[2].GetActivityTaskScheduledEventAttributes().GetWorkflowTaskCompletedEventId())
		s.Len(second.GetActivityTasks(), 1)
		s.NotEmpty(second.GetActivityTasks()[0].GetTaskToken())

		lastRequest := &workflowservice.CommitWorkflowProgressRequest{
			Namespace: tv.Namespace().Name().String(), ActivityTaskToken: second.GetActivityTasks()[0].GetTaskToken(),
			Identity: "local-worker", ExpectedNextEventId: 9, TimeAnchorEventId: 3,
			DeploymentOptions:        deploymentOptions,
			ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("B done")},
			ActivityCompletedOffset:  durationpb.New(4 * time.Second),
			ElapsedSinceAnchorAtSend: durationpb.New(5 * time.Second),
			Items: []*workflowservice.WorkflowProgressItem{{
				Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
					},
				}},
				ElapsedSinceAnchor: durationpb.New(4 * time.Second),
			}},
		}
		lastHistory := s.captureWrittenHistory(1)
		_, err = s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
			NamespaceId: tv.NamespaceID().String(), CommitRequest: lastRequest,
		})
		s.NoError(err)
		terminal := <-lastHistory
		s.EqualHistoryEvents(`
  9 ActivityTaskStarted
  10 ActivityTaskCompleted
  11 WorkflowExecutionCompleted`, terminal)
		s.Equal(int64(10), terminal[2].GetLastProcessedEventId())
		s.Zero(terminal[2].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId())
	})
	s.Run("fast B and timer results join A progress commit", func() {
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(string) bool { return true }
		deploymentOptions := &deploymentpb.WorkerDeploymentOptions{
			DeploymentName: "progress", BuildId: "build-1",
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
		}
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		_, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
		schedule := func(id string) *commandpb.Command {
			return &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "activity"},
						TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
					},
				},
			}
		}
		initialHistory := s.captureWrittenHistory(1)
		first, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: taskToken, Identity: "local-worker",
				VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentOptions: deploymentOptions,
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
				CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: schedule("A")},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}},
				PendingActivities: []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
					StartedOffset: durationpb.New(0),
				}},
			},
		})
		s.NoError(err)
		<-initialHistory
		complete := &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		}
		progressHistory := s.captureWrittenHistory(1)
		_, err = s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
			NamespaceId: tv.NamespaceID().String(),
			CommitRequest: &workflowservice.CommitWorkflowProgressRequest{
				Namespace: tv.Namespace().Name().String(), ActivityTaskToken: first.GetActivityTasks()[0].GetTaskToken(),
				Identity: "local-worker", ExpectedNextEventId: 6, TimeAnchorEventId: 3,
				DeploymentOptions:        deploymentOptions,
				ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")},
				ActivityCompletedOffset:  durationpb.New(2 * time.Second),
				ElapsedSinceAnchorAtSend: durationpb.New(5 * time.Second),
				SdkMetadata:              &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101}},
				Items: []*workflowservice.WorkflowProgressItem{
					{Value: &workflowservice.WorkflowProgressItem_Command{Command: schedule("B")}, ElapsedSinceAnchor: durationpb.New(2 * time.Second)},
					{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
						EventId: 2, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
						Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
							ScheduledEventId: 1, Attempt: 1,
						}},
					}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second)},
					{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
						EventId: 3, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
						Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
							ScheduledEventId: 1, StartedEventId: 2, Result: payloads.EncodeString("B done"),
						}},
					}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second),
						SdkMetadata: &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101, 102}}},
					{Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
						CommandType: enumspb.COMMAND_TYPE_START_TIMER,
						Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
							TimerId: "T", StartToFireTimeout: durationpb.New(time.Second),
						}},
					}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second)},
					{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
						EventId: 5, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
						Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{
							TimerId: "T", StartedEventId: 4,
						}},
					}}, ElapsedSinceAnchor: durationpb.New(4 * time.Second),
						SdkMetadata: &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101, 102, 103}}},
					{Value: &workflowservice.WorkflowProgressItem_Command{Command: complete}, ElapsedSinceAnchor: durationpb.New(4 * time.Second)},
				},
			},
		})
		s.NoError(err)
		events := <-progressHistory
		s.EqualHistoryEvents(`
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 ActivityTaskScheduled
  9 ActivityTaskStarted
  10 ActivityTaskCompleted
  11 TimerStarted
  12 TimerFired
  13 WorkflowExecutionCompleted`, events)
		s.Equal(int64(7), events[2].GetLastProcessedEventId())
		s.Equal(int64(10), events[5].GetLastProcessedEventId())
		s.Equal(int64(12), events[7].GetLastProcessedEventId())
		s.Equal(time.Second, events[6].GetEventTime().AsTime().Sub(events[5].GetEventTime().AsTime()))
		s.Equal([]uint32{101}, events[1].GetWorkflowProgressMetadata().GetLangUsedFlags())
		s.Equal([]uint32{101, 102}, events[4].GetWorkflowProgressMetadata().GetLangUsedFlags())
		s.Equal([]uint32{101, 102, 103}, events[6].GetWorkflowProgressMetadata().GetLangUsedFlags())
	})
	s.Run("disabled rollout rejects new event-driven selection", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(name string) bool {
			return name == "another-namespace"
		}
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		_, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: taskToken, Identity: "local-worker",
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
				VersioningBehavior:             enumspb.VERSIONING_BEHAVIOR_PINNED,
				DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName: "progress", BuildId: "build-1",
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
				},
			},
		})
		var disabled *serviceerror.FailedPrecondition
		s.ErrorAs(err, &disabled)
	})
	s.Run("disabled rollout rejects progress commit", func() {
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(string) bool { return true }
		deploymentOptions := &deploymentpb.WorkerDeploymentOptions{
			DeploymentName: "progress", BuildId: "build-1",
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
		}
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		_, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
		written := s.captureWrittenHistory(1)
		first, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: taskToken, Identity: "local-worker",
				VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentOptions: deploymentOptions,
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
				CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
					Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
							ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
								ActivityId: "A", ActivityType: &commonpb.ActivityType{Name: "activity"},
								TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
							},
						},
					}},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}},
				PendingActivities: []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
					StartedOffset: durationpb.New(0),
				}},
			},
		})
		s.NoError(err)
		<-written
		// Roll the setting back for this namespace after the event-driven workflow already exists.
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(name string) bool {
			return name == "another-namespace"
		}
		_, err = s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
			NamespaceId: tv.NamespaceID().String(),
			CommitRequest: &workflowservice.CommitWorkflowProgressRequest{
				Namespace: tv.Namespace().Name().String(), ActivityTaskToken: first.GetActivityTasks()[0].GetTaskToken(),
				Identity: "local-worker", ExpectedNextEventId: 6, TimeAnchorEventId: 3,
				DeploymentOptions:        deploymentOptions,
				ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")},
				ActivityCompletedOffset:  durationpb.New(2 * time.Second),
				ElapsedSinceAnchorAtSend: durationpb.New(3 * time.Second),
			},
		})
		var disabled *serviceerror.FailedPrecondition
		s.ErrorAs(err, &disabled)
	})
	s.Run("stale cursor rejects the whole batch", func() {
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(string) bool { return true }
		deploymentOptions := &deploymentpb.WorkerDeploymentOptions{
			DeploymentName: "progress", BuildId: "build-1",
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
		}
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		_, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
		written := s.captureWrittenHistory(1)
		first, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: taskToken, Identity: "local-worker",
				VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentOptions: deploymentOptions,
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
				CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
					Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
							ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
								ActivityId: "A", ActivityType: &commonpb.ActivityType{Name: "activity"},
								TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
							},
						},
					}},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}},
				PendingActivities: []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
					StartedOffset: durationpb.New(0),
				}},
			},
		})
		s.NoError(err)
		<-written
		_, err = s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
			NamespaceId: tv.NamespaceID().String(),
			CommitRequest: &workflowservice.CommitWorkflowProgressRequest{
				Namespace: tv.Namespace().Name().String(), ActivityTaskToken: first.GetActivityTasks()[0].GetTaskToken(),
				Identity: "local-worker", ExpectedNextEventId: 7, TimeAnchorEventId: 3,
				DeploymentOptions:        deploymentOptions,
				ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")},
				ActivityCompletedOffset:  durationpb.New(2 * time.Second),
				ElapsedSinceAnchorAtSend: durationpb.New(3 * time.Second),
			},
		})
		var conflict *serviceerror.Aborted
		s.ErrorAs(err, &conflict)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) TestProgressPendingRetryMayBeScheduledAfterSend() {
	request := &workflowservice.CommitWorkflowProgressRequest{
		ActivityCompletedOffset:  durationpb.New(2 * time.Second),
		ElapsedSinceAnchorAtSend: durationpb.New(3 * time.Second),
		Items: []*workflowservice.WorkflowProgressItem{{
			Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			}},
			ElapsedSinceAnchor: durationpb.New(2 * time.Second),
		}},
		PendingActivities: []*workflowservice.PendingActivityHandoff{{
			ScheduledCommandPosition:  1,
			Attempt:                   2,
			LastAttemptCompleteOffset: durationpb.New(2500 * time.Millisecond),
			NextAttemptScheduleOffset: durationpb.New(4 * time.Second),
		}},
	}
	s.NoError(validateProgressOffsets(request))
	request.PendingActivities[0].NextAttemptScheduleOffset = durationpb.New(time.Second)
	s.Error(validateProgressOffsets(request))
}

func (s *WorkflowTaskCompletedHandlerSuite) TestWorkflowTaskCompletionPagination() {
	s.Run("Single page completion unchanged when pagination enabled", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Commands:  s.UpdateAcceptCompleteCommands(tv),
				Messages:  s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Two page completion merges commands", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		// Page 0: intermediate, carries the accept command only
		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCommands(tv),
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Final page: carries the complete command and the messages
		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Commands:   s.UpdateCompleteCommands(tv),
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Merged pages stay reserved until the transaction is persisted", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		// The workflow context takes the shard's metrics handler when it is created.
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		s.mockShard.SetMetricsHandler(metricsHandler)
		inflightBytes := func() float64 {
			recordings := capture.SnapshotMetric(metrics.WorkflowTaskCompletionBufferInflightBytes.Name())
			s.Require().NotEmpty(recordings)
			return recordings[len(recordings)-1].Value.(float64)
		}

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCommands(tv),
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)
		reserved := inflightBytes()
		s.Positive(reserved)

		var inflightAtPersist float64
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
				inflightAtPersist = inflightBytes()
				return tests.UpdateWorkflowExecutionResponse, nil
			}).Times(1)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Commands:   s.UpdateCompleteCommands(tv),
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)
		s.InDelta(reserved, inflightAtPersist, 0, "merged pages must stay reserved while the transaction is persisted")
		s.Zero(inflightBytes(), "merged pages must be released once the transaction is persisted")
	})

	s.Run("Buffer lost on eviction between pages", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		wfContext.Clear()

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer cleared when the workflow task times out", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		taskToken := &tokenspb.Task{}
		s.NoError(taskToken.Unmarshal(serializedTaskToken))

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Time out the started workflow task
		ctx := context.Background()
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(tests.UpdateWorkflowExecutionResponse, nil).AnyTimes()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		startedWFT := ms.GetStartedWorkflowTask()
		s.NotNil(startedWFT)
		_, err = ms.AddWorkflowTaskTimedOutEvent(startedWFT)
		s.NoError(err)
		s.NoError(wfContext.UpdateWorkflowExecutionAsActive(ctx, s.workflowTaskCompletedHandler.shardContext))

		// A late final page referencing the timed-out workflow task must be reported as
		// buffer-lost, not silently merged against a stale buffer.
		_, _, err = wfContext.GetMergedTaskCompletionPages(
			taskToken.GetScheduledEventId(),
			taskToken.Attempt,
			&workflowservice.RespondWorkflowTaskCompletedRequest{PageNumber: 1},
		)
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer cleared when the workflow is closed", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		taskToken := &tokenspb.Task{}
		s.NoError(taskToken.Unmarshal(serializedTaskToken))

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Close the workflow (run timeout)
		ctx := context.Background()
		s.mockExecutionMgr.EXPECT().SetWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.SetWorkflowExecutionResponse{}, nil).AnyTimes()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		s.NoError(workflow.TimeoutWorkflow(ms, enumspb.RETRY_STATE_TIMEOUT, ""))
		s.NoError(wfContext.SubmitClosedWorkflowSnapshot(ctx, s.workflowTaskCompletedHandler.shardContext, historyi.TransactionPolicyActive))

		// A late final page referencing the closed WFT must be reported as
		// buffer lost, not silently merged against a stale buffer.
		_, _, err = wfContext.GetMergedTaskCompletionPages(
			taskToken.GetScheduledEventId(),
			taskToken.Attempt,
			&workflowservice.RespondWorkflowTaskCompletedRequest{PageNumber: 1},
		)
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer lost when an intermediate page is missing", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				PageNumber: 2,
				Identity:   tv.Any().String(),
			},
		})
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Duplicate intermediate page is idempotent", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		for range 2 {
			resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:        serializedTaskToken,
					Commands:         s.UpdateAcceptCompleteCommands(tv),
					IntermediatePage: true,
					PageNumber:       0,
					Identity:         tv.Any().String(),
				},
			})
			s.NoError(err)
			s.NotNil(resp)
		}

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Empty intermediate page is rejected", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.Error(err)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)
	})

	s.Run("Per workflow buffer overflow terminates the workflow", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		// Set a small limit, any non-empty page exceeds it.
		s.workflowTaskCompletedHandler.config.WorkflowTaskCompletionBufferSizeLimit = func(string) int { return 1 }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
		writtenHistoryCh := s.captureWrittenHistory(1)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:         serializedTaskToken,
				Commands:          []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage:  true,
				PageNumber:        0,
				Identity:          tv.Any().String(),
				DeploymentOptions: tv.WorkerDeploymentOptions(true),
			},
		})
		s.Error(err)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)

		s.EqualHistoryEvents(`
  4 WorkflowTaskFailed
  5 WorkflowExecutionTerminated`, <-writtenHistoryCh)
		s.requireCounterHasWorkerDeploymentTags(metrics.FailedWorkflowTasksCounter.Name(), tv, true)
	})

	s.Run("Pagination request rejected when pagination is disabled", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return false }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.Error(err)
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.ErrorContains(err, "pagination is disabled")
	})
}

// orderedTimerItems returns an ordered completion stream with two local timer cycles
// followed by a trailing workflow completion. Each call builds new items.
func orderedTimerItems() []*workflowservice.WorkflowTaskCommandOrEvent {
	startTimer := func(id string, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId: id, StartToFireTimeout: durationpb.New(time.Second),
				}},
			}},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	timerFired := func(position, started int64, id string, offset time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
				EventId: position, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
				Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{
					TimerId: id, StartedEventId: started,
				}},
			}},
			ElapsedSinceTaskDelivery: durationpb.New(offset),
		}
	}
	return []*workflowservice.WorkflowTaskCommandOrEvent{
		startTimer("a", 0),
		timerFired(2, 1, "a", time.Second),
		startTimer("b", time.Second),
		timerFired(4, 3, "b", 2*time.Second),
		{
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			}},
			ElapsedSinceTaskDelivery: durationpb.New(2 * time.Second),
		},
	}
}

func orderedIntermediatePage(
	taskToken []byte,
	pageNumber int32,
	items []*workflowservice.WorkflowTaskCommandOrEvent,
) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken:             taskToken,
		Identity:              "ordered-worker",
		WorkflowHistoryFormat: enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
		IntermediatePage:      true,
		PageNumber:            pageNumber,
		CommandsAndEvents:     items,
	}
}

func orderedFinalPage(
	taskToken []byte,
	pageNumber int32,
	items []*workflowservice.WorkflowTaskCommandOrEvent,
) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken:                      taskToken,
		Identity:                       "ordered-worker",
		WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
		ElapsedSinceTaskDeliveryAtSend: durationpb.New(2 * time.Second),
		PageNumber:                     pageNumber,
		CommandsAndEvents:              items,
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) invokeCompletion(
	tv *testvars.TestVars,
	request *workflowservice.RespondWorkflowTaskCompletedRequest,
) (*historyservice.RespondWorkflowTaskCompletedResponse, error) {
	return s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId:     tv.NamespaceID().String(),
		CompleteRequest: request,
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) newOrderedPaginationWorkflow(paginationEnabled bool) (*testvars.TestVars, historyi.WorkflowContext, []byte) {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return paginationEnabled }
	wfContext, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
	return tv, wfContext, taskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) TestOrderedWorkflowTaskCompletionPagination() {
	// Each subtest gets fresh mocks, so the unpaginated reference history is recorded
	// in its own subtest.
	var expected []*historypb.HistoryEvent
	s.Run("Unpaginated reference completion", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		unpaginatedHistory := s.captureWrittenHistory(1)
		_, err := s.invokeCompletion(tv, orderedFinalPage(taskToken, 0, orderedTimerItems()))
		s.NoError(err)
		expected = <-unpaginatedHistory
	})

	s.Run("Three page completion matches the unpaginated history", func() {
		s.Require().NotEmpty(expected)
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		items := orderedTimerItems()
		resp, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, items[:2]))
		s.NoError(err)
		s.NotNil(resp)
		resp, err = s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 1, items[2:3]))
		s.NoError(err)
		s.NotNil(resp)
		paginatedHistory := s.captureWrittenHistory(1)
		_, err = s.invokeCompletion(tv, orderedFinalPage(taskToken, 2, items[3:]))
		s.NoError(err)
		actual := <-paginatedHistory

		s.EqualHistoryEvents(`
  4 TimerStarted
  5 TimerFired
  6 TimerStarted
  7 TimerFired
  8 WorkflowTaskCompleted
  9 WorkflowExecutionCompleted`, actual)
		s.Require().Len(actual, len(expected))
		for i := range expected {
			s.Equal(
				expected[i].GetEventTime().AsTime().Sub(expected[0].GetEventTime().AsTime()),
				actual[i].GetEventTime().AsTime().Sub(actual[0].GetEventTime().AsTime()),
				"event %d time offset", expected[i].GetEventId())
			want := common.CloneProto(expected[i])
			got := common.CloneProto(actual[i])
			want.EventTime, got.EventTime = nil, nil
			want.TaskId, got.TaskId = 0, 0
			protorequire.ProtoEqual(s.T(), want, got)
		}
		s.Equal(int64(4), actual[1].GetTimerFiredEventAttributes().GetStartedEventId())
		s.Equal(int64(6), actual[3].GetTimerFiredEventAttributes().GetStartedEventId())
	})

	s.Run("Pending activity position points into an earlier page", func() {
		tv, wfContext, taskToken := s.newOrderedPaginationWorkflow(true)
		scheduleActivity := &workflowservice.WorkflowTaskCommandOrEvent{
			ElapsedSinceTaskDelivery: durationpb.New(0),
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: "local-activity", ActivityType: &commonpb.ActivityType{Name: "activity"},
						TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
						RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 5},
					},
				},
			}},
		}
		startTimer := &workflowservice.WorkflowTaskCommandOrEvent{
			ElapsedSinceTaskDelivery: durationpb.New(0),
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId: "timer", StartToFireTimeout: durationpb.New(time.Hour),
				}},
			}},
		}
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, []*workflowservice.WorkflowTaskCommandOrEvent{scheduleActivity}))
		s.NoError(err)
		_, err = s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 1, []*workflowservice.WorkflowTaskCommandOrEvent{startTimer}))
		s.NoError(err)

		// The final page carries no items of its own, only the handoff for the
		// activity scheduled on page 0.
		final := orderedFinalPage(taskToken, 2, nil)
		final.PendingActivities = []*workflowservice.PendingActivityHandoff{{
			ScheduledCommandPosition: 1, Attempt: 2, RunningLocally: true,
			LastFailure:               &failurepb.Failure{Message: "first attempt failed"},
			LastAttemptCompleteOffset: durationpb.New(time.Second),
			StartedOffset:             durationpb.New(2 * time.Second),
		}}
		writtenHistory := s.captureWrittenHistory(1)
		resp, err := s.invokeCompletion(tv, final)
		s.NoError(err)
		s.EqualHistoryEvents(`
  4 ActivityTaskScheduled
  5 WorkflowTaskCompleted
  6 TimerStarted`, <-writtenHistory)

		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		ai, ok := ms.GetActivityInfo(4)
		s.True(ok)
		s.Equal(int32(2), ai.GetAttempt())
		s.Equal("first attempt failed", ai.GetRetryLastFailure().GetMessage())
		s.Equal(common.TransientEventID, ai.GetStartedEventId())
		s.Len(resp.GetActivityTasks(), 1)
		s.Equal("local-activity", resp.GetActivityTasks()[0].GetActivityId())
	})

	s.Run("Buffer lost when an ordered page is missing", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		items := orderedTimerItems()
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, items[:2]))
		s.NoError(err)

		_, err = s.invokeCompletion(tv, orderedFinalPage(taskToken, 2, items[2:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer lost when the context is evicted between ordered pages", func() {
		tv, wfContext, taskToken := s.newOrderedPaginationWorkflow(true)
		items := orderedTimerItems()
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, items[:2]))
		s.NoError(err)

		wfContext.Clear()

		_, err = s.invokeCompletion(tv, orderedFinalPage(taskToken, 1, items[2:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Legacy intermediate page with ordered final page is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		_, err := s.invokeCompletion(tv, &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:        taskToken,
			Identity:         "ordered-worker",
			Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
			IntermediatePage: true,
			PageNumber:       0,
		})
		s.NoError(err)

		_, err = s.invokeCompletion(tv, orderedFinalPage(taskToken, 1, orderedTimerItems()))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "history format")
	})

	s.Run("Ordered intermediate page with legacy final page is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:2]))
		s.NoError(err)

		_, err = s.invokeCompletion(tv, &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:  taskToken,
			Identity:   "ordered-worker",
			Commands:   []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
			PageNumber: 1,
		})
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "history format")
	})

	s.Run("Legacy intermediate page after an ordered one is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:2]))
		s.NoError(err)

		_, err = s.invokeCompletion(tv, &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:        taskToken,
			Identity:         "ordered-worker",
			Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
			IntermediatePage: true,
			PageNumber:       1,
		})
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "history format")
	})

	s.Run("Intermediate ordered page with pending activities is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		page := orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:1])
		page.PendingActivities = []*workflowservice.PendingActivityHandoff{{ScheduledCommandPosition: 1, Attempt: 1}}
		_, err := s.invokeCompletion(tv, page)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "only commands_and_events items")
	})

	s.Run("Intermediate ordered page with messages is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		page := orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:1])
		page.Messages = []*protocolpb.Message{{Id: "message"}}
		_, err := s.invokeCompletion(tv, page)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "only commands_and_events items")
	})

	s.Run("Empty intermediate ordered page is rejected", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, nil))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
	})

	s.Run("Ordered final page requires elapsed time at send", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:2]))
		s.NoError(err)

		final := orderedFinalPage(taskToken, 1, orderedTimerItems()[2:])
		final.ElapsedSinceTaskDeliveryAtSend = nil
		_, err = s.invokeCompletion(tv, final)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "elapsed time at send")
	})

	s.Run("Per workflow buffer limit applies to ordered items", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(true)
		s.workflowTaskCompletedHandler.config.WorkflowTaskCompletionBufferSizeLimit = func(string) int { return 1 }
		writtenHistory := s.captureWrittenHistory(1)

		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:1]))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.EqualHistoryEvents(`
  4 WorkflowTaskFailed
  5 WorkflowExecutionTerminated`, <-writtenHistory)
	})

	s.Run("Ordered pagination rejected when pagination is disabled", func() {
		tv, _, taskToken := s.newOrderedPaginationWorkflow(false)
		_, err := s.invokeCompletion(tv, orderedIntermediatePage(taskToken, 0, orderedTimerItems()[:2]))
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.ErrorContains(err, "pagination is disabled")

		_, err = s.invokeCompletion(tv, orderedFinalPage(taskToken, 1, orderedTimerItems()[2:]))
		s.ErrorAs(err, &failedPrecondition)
		s.ErrorContains(err, "pagination is disabled")
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) createStartedWorkflowWithStartedWFT(tv *testvars.TestVars) (historyi.WorkflowContext, []byte) {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:      1,
			NamespaceId:  tv.NamespaceID().String(),
			StartRequest: startRequest,
		},
	)

	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.TaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
	)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(ctx, ms)}, nil
		}).AnyTimes()

	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	return wfContext, serializedTaskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) expectNewWorkflowTaskResponse(tv *testvars.TestVars) {
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(tv.NamespaceID()).Return(tv.NamespaceName(), nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchResponse{}, nil).AnyTimes()
	visibilityMgr := manager.NewMockVisibilityManager(s.controller)
	visibilityMgr.EXPECT().GetIndexName().Return("").AnyTimes()
	s.workflowTaskCompletedHandler.persistenceVisibilityMgr = visibilityMgr
	s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
}

func (s *WorkflowTaskCompletedHandlerSuite) TestInlineWorkflowTaskKeepsWorkerControlQueue() {
	for _, workerControlQueue := range []string{"worker-control", ""} {
		s.Run("normal workflow task/"+workerControlQueue, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.expectNewWorkflowTaskResponse(tv)
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
			wfContext := s.createStartedWorkflow(tv)
			updRequestMsg, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)
			wfContext.(*workflow.ContextImpl).MutableState.GetExecutionInfo().WorkflowTaskWorkerControlQueue = workerControlQueue

			resp, err := s.workflowTaskCompletedHandler.Invoke(metrics.AddMetricsContext(context.Background()), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:                  serializedTaskToken,
					Commands:                   s.UpdateAcceptCompleteCommands(tv),
					Messages:                   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
					Identity:                   tv.Any().String(),
					ReturnNewWorkflowTask:      true,
					ForceCreateNewWorkflowTask: true,
				},
			})
			s.NoError(err)
			s.NotNil(resp.GetNewWorkflowTask())

			newWorkflowTask := wfContext.(*workflow.ContextImpl).MutableState.GetStartedWorkflowTask()
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, newWorkflowTask.Type)
			s.Equal(workerControlQueue, newWorkflowTask.WorkerControlQueue)
		})

		s.Run("speculative workflow task/"+workerControlQueue, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.expectNewWorkflowTaskResponse(tv)
			wfContext := s.createStartedWorkflow(tv)
			updRequestMsg, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)
			ms := wfContext.(*workflow.ContextImpl).MutableState
			ms.GetExecutionInfo().WorkflowTaskWorkerControlQueue = workerControlQueue

			// An update admitted while the workflow task is running makes the completion start a speculative task.
			ctx := metrics.AddMetricsContext(context.Background())
			nextUpd, _, err := wfContext.UpdateRegistry(ctx).FindOrCreate(ctx, "next-"+tv.UpdateID())
			s.NoError(err)
			s.NoError(nextUpd.Admit(
				&updatepb.Request{Meta: &updatepb.Meta{UpdateId: "next-" + tv.UpdateID()}, Input: &updatepb.Input{Name: tv.HandlerName()}},
				workflow.WithEffects(effect.Immediate(ctx), ms),
			))

			resp, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:             serializedTaskToken,
					Messages:              s.UpdateRejectMessages(tv, updRequestMsg),
					Identity:              tv.Any().String(),
					ReturnNewWorkflowTask: true,
				},
			})
			s.NoError(err)
			s.NotNil(resp.GetNewWorkflowTask())

			newWorkflowTask := wfContext.(*workflow.ContextImpl).MutableState.GetStartedWorkflowTask()
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE, newWorkflowTask.Type)
			s.Equal(workerControlQueue, newWorkflowTask.WorkerControlQueue)
		})
	}
}

var progressPaginationDeployment = &deploymentpb.WorkerDeploymentOptions{
	DeploymentName: "progress", BuildId: "build-1",
	WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
}

func progressScheduleActivity(tv *testvars.TestVars, id string, input *commonpb.Payloads) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "activity"},
				TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute), Input: input,
			},
		},
	}
}

// progressBatchItems is a progress batch in which B is scheduled and completes
// locally, a timer fires and the workflow completes.
func progressBatchItems(tv *testvars.TestVars) []*workflowservice.WorkflowProgressItem {
	return []*workflowservice.WorkflowProgressItem{
		{Value: &workflowservice.WorkflowProgressItem_Command{Command: progressScheduleActivity(tv, "B", nil)}, ElapsedSinceAnchor: durationpb.New(2 * time.Second)},
		{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
			EventId: 2, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
			Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
				ScheduledEventId: 1, Attempt: 1,
			}},
		}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second)},
		{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
			EventId: 3, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
				ScheduledEventId: 1, StartedEventId: 2, Result: payloads.EncodeString("B done"),
			}},
		}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second),
			SdkMetadata: &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101, 102}}},
		{Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_START_TIMER,
			Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
				TimerId: "T", StartToFireTimeout: durationpb.New(time.Second),
			}},
		}}, ElapsedSinceAnchor: durationpb.New(3 * time.Second)},
		{Value: &workflowservice.WorkflowProgressItem_Event{Event: &historypb.HistoryEvent{
			EventId: 5, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
			Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{
				TimerId: "T", StartedEventId: 4,
			}},
		}}, ElapsedSinceAnchor: durationpb.New(4 * time.Second),
			SdkMetadata: &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101, 102, 103}}},
		{Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		}}, ElapsedSinceAnchor: durationpb.New(4 * time.Second)},
	}
}

func progressIntermediatePage(
	tv *testvars.TestVars,
	activityToken []byte,
	pageNumber int32,
	items []*workflowservice.WorkflowProgressItem,
) *workflowservice.CommitWorkflowProgressRequest {
	return &workflowservice.CommitWorkflowProgressRequest{
		Namespace: tv.Namespace().Name().String(), ActivityTaskToken: activityToken,
		Identity: "local-worker", ExpectedNextEventId: 6,
		IntermediatePage: true, PageNumber: pageNumber, Items: items,
	}
}

func progressFinalPage(
	tv *testvars.TestVars,
	activityToken []byte,
	pageNumber int32,
	items []*workflowservice.WorkflowProgressItem,
) *workflowservice.CommitWorkflowProgressRequest {
	return &workflowservice.CommitWorkflowProgressRequest{
		Namespace: tv.Namespace().Name().String(), ActivityTaskToken: activityToken,
		Identity: "local-worker", ExpectedNextEventId: 6, TimeAnchorEventId: 3,
		DeploymentOptions:        progressPaginationDeployment,
		ActivityOutcome:          &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")},
		ActivityCompletedOffset:  durationpb.New(2 * time.Second),
		ElapsedSinceAnchorAtSend: durationpb.New(5 * time.Second),
		SdkMetadata:              &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{101}},
		PageNumber:               pageNumber,
		Items:                    items,
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) commitProgress(
	tv *testvars.TestVars,
	request *workflowservice.CommitWorkflowProgressRequest,
) (*historyservice.CommitWorkflowProgressResponse, error) {
	return s.workflowTaskCompletedHandler.CommitWorkflowProgress(context.Background(), &historyservice.CommitWorkflowProgressRequest{
		NamespaceId: tv.NamespaceID().String(), CommitRequest: request,
	})
}

// newProgressPaginationWorkflow starts an event-driven workflow whose first workflow
// task scheduled activity A running locally, and returns A's activity task token. The
// next event ID is 6 and the time anchor is event 3.
func (s *WorkflowTaskCompletedHandlerSuite) newProgressPaginationWorkflow() (*testvars.TestVars, historyi.WorkflowContext, []byte) {
	// A fixed task queue keeps events comparable across subtests.
	tv := testvars.New(s.T()).WithTaskQueue("progress-pagination")
	tv = tv.WithRunID(tv.Any().RunID())
	s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(string) bool { return true }
	s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext, taskToken := s.createStartedWorkflowWithStartedWFT(tv)
	written := s.captureWrittenHistory(1)
	first, err := s.invokeCompletion(tv, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: taskToken, Identity: "local-worker",
		VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentOptions: progressPaginationDeployment,
		WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_EVENT_DRIVEN,
		ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Second),
		CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
			Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: progressScheduleActivity(tv, "A", nil)},
			ElapsedSinceTaskDelivery: durationpb.New(0),
		}},
		PendingActivities: []*workflowservice.PendingActivityHandoff{{
			ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
			StartedOffset: durationpb.New(0),
		}},
	})
	s.NoError(err)
	s.EqualHistoryEvents(`
  4 ActivityTaskScheduled
  5 WorkflowTaskCompleted`, <-written)
	s.Require().Len(first.GetActivityTasks(), 1)
	return tv, wfContext, first.GetActivityTasks()[0].GetTaskToken()
}

func (s *WorkflowTaskCompletedHandlerSuite) TestCommitWorkflowProgressPagination() {
	const expectedHistory = `
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 ActivityTaskScheduled
  9 ActivityTaskStarted
  10 ActivityTaskCompleted
  11 TimerStarted
  12 TimerFired
  13 WorkflowExecutionCompleted`
	// Each subtest gets fresh mocks, so the unpaginated reference history is recorded
	// in its own subtest.
	var expected []*historypb.HistoryEvent
	s.Run("Unpaginated reference commit", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		written := s.captureWrittenHistory(1)
		_, err := s.commitProgress(tv, progressFinalPage(tv, activityToken, 0, progressBatchItems(tv)))
		s.NoError(err)
		expected = <-written
		s.EqualHistoryEvents(expectedHistory, expected)
	})

	s.Run("Three page commit matches the unpaginated history", func() {
		s.Require().NotEmpty(expected)
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		// Intermediate pages commit nothing: the strict mock fails on an unexpected write.
		resp, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)
		protorequire.ProtoEqual(s.T(), &historyservice.CommitWorkflowProgressResponse{}, resp)
		resp, err = s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 1, items[2:4]))
		s.NoError(err)
		protorequire.ProtoEqual(s.T(), &historyservice.CommitWorkflowProgressResponse{}, resp)

		written := s.captureWrittenHistory(1)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 2, items[4:]))
		s.NoError(err)
		actual := <-written
		s.EqualHistoryEvents(expectedHistory, actual)
		s.Require().Len(actual, len(expected))
		for i := range expected {
			s.Equal(
				expected[i].GetEventTime().AsTime().Sub(expected[0].GetEventTime().AsTime()),
				actual[i].GetEventTime().AsTime().Sub(actual[0].GetEventTime().AsTime()),
				"event %d time offset", expected[i].GetEventId())
			want := common.CloneProto(expected[i])
			got := common.CloneProto(actual[i])
			want.EventTime, got.EventTime = nil, nil
			want.TaskId, got.TaskId = 0, 0
			if attrs := want.GetActivityTaskStartedEventAttributes(); attrs != nil {
				attrs.RequestId = got.GetActivityTaskStartedEventAttributes().GetRequestId()
			}
			protorequire.ProtoEqual(s.T(), want, got)
		}
	})

	s.Run("Merged pages stay reserved until the batch is persisted", func() {
		// The workflow context takes the shard's metrics handler when it is created.
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		s.mockShard.SetMetricsHandler(metricsHandler)
		inflightBytes := func() float64 {
			recordings := capture.SnapshotMetric(metrics.WorkflowTaskCompletionBufferInflightBytes.Name())
			s.Require().NotEmpty(recordings)
			return recordings[len(recordings)-1].Value.(float64)
		}
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:3]))
		s.NoError(err)
		reserved := inflightBytes()
		s.Positive(reserved)

		var inflightAtPersist float64
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
				inflightAtPersist = inflightBytes()
				return tests.UpdateWorkflowExecutionResponse, nil
			}).Times(1)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, items[3:]))
		s.NoError(err)
		s.InDelta(reserved, inflightAtPersist, 0, "merged pages must stay reserved while the batch is persisted")
		s.Zero(inflightBytes(), "merged pages must be released once the batch is persisted")
	})

	s.Run("Pending activity position points into an earlier page", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, []*workflowservice.WorkflowProgressItem{{
			Value:              &workflowservice.WorkflowProgressItem_Command{Command: progressScheduleActivity(tv, "B", nil)},
			ElapsedSinceAnchor: durationpb.New(2 * time.Second),
		}}))
		s.NoError(err)
		final := progressFinalPage(tv, activityToken, 1, []*workflowservice.WorkflowProgressItem{{
			Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId: "T", StartToFireTimeout: durationpb.New(time.Minute),
				}},
			}},
			ElapsedSinceAnchor: durationpb.New(2 * time.Second),
		}})
		// Position 1 is the schedule command in page 0 of the joined stream.
		final.PendingActivities = []*workflowservice.PendingActivityHandoff{{
			ScheduledCommandPosition: 1, Attempt: 1, RunningLocally: true,
			StartedOffset: durationpb.New(3 * time.Second),
		}}
		written := s.captureWrittenHistory(1)
		resp, err := s.commitProgress(tv, final)
		s.NoError(err)
		s.EqualHistoryEvents(`
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 ActivityTaskScheduled
  9 TimerStarted`, <-written)
		s.Require().Len(resp.GetActivityTasks(), 1)
		s.Equal("B", resp.GetActivityTasks()[0].GetActivityId())
	})

	s.Run("Buffer lost when an intermediate page is missing", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 2, items[4:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer lost on eviction between pages", func() {
		tv, wfContext, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)
		_, err = s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 1, items[2:4]))
		s.NoError(err)
		wfContext.Clear()
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 2, items[4:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Intermediate page may only carry items", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		for name, mutate := range map[string]func(*workflowservice.CommitWorkflowProgressRequest){
			"completed_result": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.ActivityOutcome = &workflowservice.CommitWorkflowProgressRequest_CompletedResult{CompletedResult: payloads.EncodeString("A done")}
			},
			"pending_activities": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.PendingActivities = []*workflowservice.PendingActivityHandoff{{ScheduledCommandPosition: 1, Attempt: 1}}
			},
			"time_anchor_event_id": func(r *workflowservice.CommitWorkflowProgressRequest) { r.TimeAnchorEventId = 3 },
			"activity_completed_offset": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.ActivityCompletedOffset = durationpb.New(time.Second)
			},
			"elapsed_since_anchor_at_send": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.ElapsedSinceAnchorAtSend = durationpb.New(time.Second)
			},
			"sdk_metadata": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{LangUsedFlags: []uint32{1}}
			},
			"deployment_options": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.DeploymentOptions = progressPaginationDeployment
			},
			"worker_version_stamp": func(r *workflowservice.CommitWorkflowProgressRequest) {
				r.WorkerVersionStamp = &commonpb.WorkerVersionStamp{BuildId: "build-1"}
			},
			"no items": func(r *workflowservice.CommitWorkflowProgressRequest) { r.Items = nil },
		} {
			request := progressIntermediatePage(tv, activityToken, 0, items[:1])
			mutate(request)
			_, err := s.commitProgress(tv, request)
			var invalidArgument *serviceerror.InvalidArgument
			s.ErrorAs(err, &invalidArgument, name)
		}
	})

	s.Run("Pagination disabled rejects pages", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(name string) bool {
			return name == "another-namespace"
		}
		items := progressBatchItems(tv)
		for _, request := range []*workflowservice.CommitWorkflowProgressRequest{
			progressIntermediatePage(tv, activityToken, 0, items[:2]),
			progressFinalPage(tv, activityToken, 1, items[2:]),
		} {
			_, err := s.commitProgress(tv, request)
			var disabled *serviceerror.FailedPrecondition
			s.ErrorAs(err, &disabled)
			s.ErrorContains(err, "pagination is disabled")
		}
	})

	s.Run("Progress disabled rejects pages", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		s.workflowTaskCompletedHandler.config.EnableWorkflowProgressCommit = func(name string) bool {
			return name == "another-namespace"
		}
		items := progressBatchItems(tv)
		for _, request := range []*workflowservice.CommitWorkflowProgressRequest{
			progressIntermediatePage(tv, activityToken, 0, items[:2]),
			progressFinalPage(tv, activityToken, 1, items[2:]),
		} {
			_, err := s.commitProgress(tv, request)
			var disabled *serviceerror.FailedPrecondition
			s.ErrorAs(err, &disabled)
			s.ErrorContains(err, "workflow progress commits are disabled")
		}
	})

	s.Run("History advanced between pages commits nothing", func() {
		tv, wfContext, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)

		// A signal moves history past the batch's expected_next_event_id.
		ctx := context.Background()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		_, err = ms.AddWorkflowExecutionSignaled("signal", nil, "client", nil, "", nil)
		s.NoError(err)
		signaled := s.captureWrittenHistory(1)
		s.NoError(wfContext.UpdateWorkflowExecutionAsActive(ctx, s.workflowTaskCompletedHandler.shardContext))
		s.EqualHistoryEvents(`
  6 WorkflowExecutionSignaled`, <-signaled)

		// The persisted signal dropped the stale buffer. The final page with the stale
		// expected_next_event_id fails and, with no further write expected by the
		// strict mock, commits nothing.
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, items[2:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("History advanced before an intermediate page", func() {
		tv, wfContext, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		ctx := context.Background()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		_, err = ms.AddWorkflowExecutionSignaled("signal", nil, "client", nil, "", nil)
		s.NoError(err)
		signaled := s.captureWrittenHistory(1)
		s.NoError(wfContext.UpdateWorkflowExecutionAsActive(ctx, s.workflowTaskCompletedHandler.shardContext))
		<-signaled

		// Pages built on a history position that can no longer commit are rejected
		// before anything is buffered.
		_, err = s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		var aborted *serviceerror.Aborted
		s.ErrorAs(err, &aborted)
	})

	s.Run("Final page with a different expected_next_event_id commits nothing", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)
		final := progressFinalPage(tv, activityToken, 1, items[2:])
		final.ExpectedNextEventId = 7
		_, err = s.commitProgress(tv, final)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
		// The buffer was consumed by the failed final page.
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, items[2:]))
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Failed final commit leaves no usable buffer", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		s.NoError(err)
		final := progressFinalPage(tv, activityToken, 1, items[2:])
		final.DeploymentOptions = &deploymentpb.WorkerDeploymentOptions{
			DeploymentName: "progress", BuildId: "build-2",
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
		}
		_, err = s.commitProgress(tv, final)
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, items[2:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer size limit applies to progress pages", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		// Any non-empty page exceeds a 1 byte per-workflow limit.
		s.workflowTaskCompletedHandler.config.WorkflowTaskCompletionBufferSizeLimit = func(string) int { return 1 }
		items := progressBatchItems(tv)
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, items[:2]))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "buffer size limit")
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, items[2:]))
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Request size limit applies per page, not to the joined batch", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		const inputSize = 3 << 19 // 1.5 MiB, below the 2 MiB blob limit
		page := func(id string) []*workflowservice.WorkflowProgressItem {
			return []*workflowservice.WorkflowProgressItem{{
				Value: &workflowservice.WorkflowProgressItem_Command{Command: progressScheduleActivity(
					tv, id, payloads.EncodeBytes(make([]byte, inputSize)))},
				ElapsedSinceAnchor: durationpb.New(2 * time.Second),
			}}
		}
		pages := [][]*workflowservice.WorkflowProgressItem{page("B"), page("C"), page("D")}
		joined := &workflowservice.CommitWorkflowProgressRequest{}
		for _, items := range pages {
			joined.Items = append(joined.Items, items...)
		}
		s.Greater(proto.Size(joined), 4<<20)

		// The joined batch as one request exceeds the per-request limit.
		_, err := s.commitProgress(tv, progressFinalPage(tv, activityToken, 0, joined.Items))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)

		_, err = s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, pages[0]))
		s.NoError(err)
		_, err = s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 1, pages[1]))
		s.NoError(err)
		written := s.captureWrittenHistory(1)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 2, pages[2]))
		s.NoError(err)
		s.EqualHistoryEvents(`
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 ActivityTaskScheduled
  9 ActivityTaskScheduled
  10 ActivityTaskScheduled`, <-written)
	})

	s.Run("Item limit applies to the joined batch", func() {
		tv, _, activityToken := s.newProgressPaginationWorkflow()
		timers := func(prefix string, n int) []*workflowservice.WorkflowProgressItem {
			items := make([]*workflowservice.WorkflowProgressItem, n)
			for i := range items {
				items[i] = &workflowservice.WorkflowProgressItem{
					Value: &workflowservice.WorkflowProgressItem_Command{Command: &commandpb.Command{
						CommandType: enumspb.COMMAND_TYPE_START_TIMER,
						Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
							TimerId: fmt.Sprintf("%s-%d", prefix, i), StartToFireTimeout: durationpb.New(time.Minute),
						}},
					}},
					ElapsedSinceAnchor: durationpb.New(2 * time.Second),
				}
			}
			return items
		}
		// Every page is within the limit, the joined stream is not.
		_, err := s.commitProgress(tv, progressIntermediatePage(tv, activityToken, 0, timers("p0", 600)))
		s.NoError(err)
		_, err = s.commitProgress(tv, progressFinalPage(tv, activityToken, 1, timers("p1", 425)))
		var invalidArgument *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArgument)
		s.ErrorContains(err, "more than the limit of 1024")
	})
}
