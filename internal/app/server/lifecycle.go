// INPUT: Process context plus fully assembled background-capable application services.
// OUTPUT: Ordered startup/stop hooks, HTTP lifetime, and continuously scheduled durable recovery loops.
// POS: Server process lifecycle boundary; domain recovery decisions remain in their owning services.
package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
)

const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	// Git 导入和外部 skill 更新会同步等待网络传输与重试，写超时需要覆盖完整操作窗口。
	httpWriteTimeout              = 6 * time.Minute
	httpIdleTimeout               = 60 * time.Second
	workflowStartupRecoveryLimit  = 100
	workflowDispatchRecoveryLimit = 100
	workflowDispatchRecoveryPoll  = 30 * time.Second
	workflowDispatchRecoveryRetry = 5 * time.Second
)

// ListenAndServe 启动后台服务与 HTTP 服务。
func (s *Server) ListenAndServe(ctx context.Context) error {
	stopBackground, err := s.startBackgroundServices(ctx)
	if err != nil {
		return err
	}
	defer stopBackground()

	httpServer := &http.Server{
		Addr:              s.config.Address(),
		Handler:           s.router,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}

	go func() {
		<-ctx.Done()
		s.api.BaseLogger().Info("收到停止信号，开始关闭 HTTP 服务")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	s.api.BaseLogger().Info("HTTP 服务开始监听",
		"addr", s.config.Address(),
		"api_prefix", s.config.APIPrefix,
		"websocket_path", s.config.WebSocketPath,
	)
	return httpServer.ListenAndServe()
}

func (s *Server) startBackgroundServices(ctx context.Context) (func(), error) {
	var stops []func()
	stopAll := func() {
		for i := len(stops) - 1; i >= 0; i-- {
			stops[i]()
		}
	}
	starters := []func(context.Context) (func(), error){
		s.startChannels,
		s.startAutomation,
		s.startRoomDelayedWakes,
		s.startRoomPublicHandoffs,
		s.startMemoryMaintenance,
		s.startGoalResume,
		s.startWorkflowActiveRunRecovery,
	}
	for _, start := range starters {
		stop, err := start(ctx)
		if err != nil {
			stopAll()
			return nil, err
		}
		if stop != nil {
			stops = append(stops, stop)
		}
	}
	if stopRuntimeIdleReclaimer := s.startRuntimeIdleSessionReclaimer(ctx); stopRuntimeIdleReclaimer != nil {
		stops = append(stops, stopRuntimeIdleReclaimer)
	}

	return stopAll, nil
}

func (s *Server) startRoomPublicHandoffs(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.RoomRealtime == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动 Room 公区 handoff 恢复器")
	stop, err := s.services.RoomRealtime.StartPublicHandoffReconciler(ctx)
	if err != nil {
		s.api.BaseLogger().Error("启动 Room 公区 handoff 恢复器失败", "err", err)
		return nil, err
	}
	return stop, nil
}

func (s *Server) startRoomDelayedWakes(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.RoomRealtime == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动 Room 延迟唤醒恢复器")
	stop, err := s.services.RoomRealtime.StartDelayedWakeScheduler(ctx)
	if err != nil {
		s.api.BaseLogger().Error("启动 Room 延迟唤醒恢复器失败", "err", err)
		return nil, err
	}
	return stop, nil
}

func (s *Server) startChannels(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.Channels == nil {
		return nil, nil
	}
	if s.services.ChannelControl != nil {
		if err := s.services.ChannelControl.LoadConfiguredChannels(ctx); err != nil {
			s.api.BaseLogger().Warn("加载 IM 通道配置失败，跳过数据库通道注册", "err", err)
		}
	}
	s.api.BaseLogger().Info("启动通道适配器",
		"discord_enabled", s.config.DiscordEnabled,
		"discord_configured", strings.TrimSpace(s.config.DiscordBotToken) != "",
		"telegram_enabled", s.config.TelegramEnabled,
		"telegram_configured", strings.TrimSpace(s.config.TelegramBotToken) != "",
		"registered_channels", s.services.Channels.RegisteredChannelTypes(),
	)
	if err := s.services.Channels.Start(ctx); err != nil {
		s.api.BaseLogger().Error("启动通道适配器失败", "err", err)
		return nil, err
	}
	return func() { s.services.Channels.Stop(context.Background()) }, nil
}

func (s *Server) startAutomation(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.Automation == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动自动化调度器")
	if err := s.services.Automation.Start(ctx); err != nil {
		s.api.BaseLogger().Error("启动自动化调度器失败", "err", err)
		return nil, err
	}
	return s.services.Automation.Stop, nil
}

func (s *Server) startMemoryMaintenance(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.MemoryMaintenance == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动记忆维护协调器")
	if err := s.services.MemoryMaintenance.Start(ctx); err != nil {
		s.api.BaseLogger().Error("启动记忆维护协调器失败", "err", err)
		return nil, err
	}
	return s.services.MemoryMaintenance.Stop, nil
}

func (s *Server) startGoalResume(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.Goal == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动 Goal durable resume")
	stop, err := s.services.Goal.StartAutoResume(
		ctx,
		newGoalContinuationDispatcher(s.services.Runtime, s.services.DM, s.services.RoomRealtime),
	)
	if err != nil {
		s.api.BaseLogger().Error("启动 Goal durable resume 失败", "err", err)
		return nil, err
	}
	return stop, nil
}

func (s *Server) startWorkflowActiveRunRecovery(ctx context.Context) (func(), error) {
	if s.services == nil || s.services.Workflow == nil {
		return nil, nil
	}
	s.api.BaseLogger().Info("启动 Workflow active run recovery")
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runWorkflowActiveRunRecovery(runCtx)
	}()
	return func() {
		stop()
		<-done
	}, nil
}

func (s *Server) runWorkflowActiveRunRecovery(ctx context.Context) {
	dispatchPassCompleted := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		s.runWorkflowDurableRecovery(ctx, dispatchPassCompleted)
	}()
	go func() {
		defer workers.Done()
		s.runWorkflowStartupRecovery(ctx, dispatchPassCompleted)
	}()
	workers.Wait()
}

func (s *Server) runWorkflowDurableRecovery(ctx context.Context, firstPassCompleted chan<- struct{}) {
	firstPass := true
	for {
		result, reconcileErr := s.drainWorkflowDueDispatches(ctx)
		replacements, replacementErr := s.services.Workflow.ReconcilePendingNodeReplacements(
			ctx,
			workflowDispatchRecoveryLimit,
		)
		reconcileErr = errors.Join(reconcileErr, replacementErr)
		if firstPass {
			close(firstPassCompleted)
			firstPass = false
		}
		if reconcileErr != nil {
			s.api.BaseLogger().Warn(
				"Workflow durable recovery 部分失败",
				"targets", result.TargetCount,
				"resumed", result.ResumedCount,
				"replacement_targets", replacements.TargetCount,
				"replacement_resumed", replacements.ResumedCount,
				"err", reconcileErr,
			)
		} else if result.TargetCount > 0 || replacements.TargetCount > 0 {
			s.api.BaseLogger().Info(
				"Workflow durable recovery 完成",
				"targets", result.TargetCount,
				"resumed", result.ResumedCount,
				"replacement_targets", replacements.TargetCount,
				"replacement_resumed", replacements.ResumedCount,
			)
		}
		if ctx.Err() != nil {
			return
		}
		delay := workflowDispatchRecoveryDelay(time.Now().UTC(), result.NextDueAt, reconcileErr != nil)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Server) runWorkflowStartupRecovery(ctx context.Context, dispatchPassCompleted <-chan struct{}) {
	select {
	case <-ctx.Done():
		return
	case <-dispatchPassCompleted:
	}
	for {
		resumed, err := s.services.Workflow.ResumeAllActiveRuns(ctx, workflowStartupRecoveryLimit)
		if err == nil {
			s.api.BaseLogger().Info("Workflow active run recovery 完成", "resumed", resumed)
			return
		}
		s.api.BaseLogger().Warn("Workflow active run recovery 部分失败", "resumed", resumed, "err", err)
		timer := time.NewTimer(workflowDispatchRecoveryRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Server) drainWorkflowDueDispatches(
	ctx context.Context,
) (workflowsvc.DueDispatchReconcileResult, error) {
	var result workflowsvc.DueDispatchReconcileResult
	var firstErr error
	for {
		batch, err := s.services.Workflow.ReconcileDueDispatches(ctx, workflowDispatchRecoveryLimit)
		result.TargetCount += batch.TargetCount
		result.ResumedCount += batch.ResumedCount
		result.NextDueAt = batch.NextDueAt
		firstErr = errors.Join(firstErr, err)
		if ctx.Err() != nil {
			return result, errors.Join(firstErr, ctx.Err())
		}
		now := time.Now().UTC()
		if batch.TargetCount == 0 ||
			batch.NextDueAt == nil ||
			batch.NextDueAt.After(now) {
			return result, firstErr
		}
		if batch.ResumedCount == 0 && err == nil {
			return result, errors.New("Workflow durable dispatch recovery made no progress on overdue targets")
		}
	}
}

func workflowDispatchRecoveryDelay(now time.Time, nextDueAt *time.Time, retry bool) time.Duration {
	if retry {
		return workflowDispatchRecoveryRetry
	}
	if nextDueAt == nil {
		return workflowDispatchRecoveryPoll
	}
	delay := nextDueAt.UTC().Sub(now.UTC())
	if delay <= 0 {
		return workflowDispatchRecoveryRetry
	}
	if delay > workflowDispatchRecoveryPoll {
		return workflowDispatchRecoveryPoll
	}
	return delay
}

func (s *Server) startRuntimeIdleSessionReclaimer(ctx context.Context) func() {
	if s.services == nil || s.services.Runtime == nil {
		return nil
	}
	idleFor := s.config.RuntimeIdleSessionTTL()
	sweepInterval := s.config.RuntimeIdleSessionSweepInterval()
	if idleFor <= 0 || sweepInterval <= 0 {
		return nil
	}

	runCtx, stop := context.WithCancel(ctx)
	s.api.BaseLogger().Info("启动 runtime 空闲 session 回收器",
		"idle_ttl_seconds", int64(idleFor.Seconds()),
		"sweep_interval_seconds", int64(sweepInterval.Seconds()),
	)
	go s.runRuntimeIdleSessionReclaimer(runCtx, sweepInterval, idleFor)
	return stop
}

func (s *Server) runRuntimeIdleSessionReclaimer(ctx context.Context, sweepInterval time.Duration, idleFor time.Duration) {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			closed, err := s.services.Runtime.CloseIdleSessions(ctx, idleFor)
			if err != nil {
				s.api.BaseLogger().Warn("runtime 空闲 session 回收失败", "closed", closed, "err", err)
				continue
			}
			if closed > 0 {
				s.api.BaseLogger().Info("runtime 空闲 session 已回收", "closed", closed)
			}
		}
	}
}
