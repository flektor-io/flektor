import { useEffect, useRef, useState } from 'preact/hooks';

import {
  type CommandReceipt,
  type AdminReceipt,
  type ControlAction,
  type ConsoleInfo,
  type DeploymentBuild,
  type ExecutionRef,
  type ExecutionSummary,
  type HostApiError,
  type HostInfo,
  type PendingExecutionStatus,
  type ScheduleOccurrencesReceipt,
  type ScheduleRecord,
  type Scope,
  type Session,
  type ScheduleWriteReceipt,
  type TimelineEntry,
  type WorkerRecord,
  changeBuildState,
  changeRolloutPolicy,
  changeScheduleState,
  getAdminReceipt,
  getConsoleInfo,
  getControlReceipt,
  getDeployment,
  getExecution,
  getHostInfo,
  getPendingExecutionStatus,
  getSchedule,
  getScheduleReceipt,
  listDeployments,
  listSchedules,
  listTimeline,
  listWorkers,
  negotiateContract,
  queryExecutions,
  submitControl,
  triggerSchedule,
} from './api';

type PendingReceipt = {
  execution: ExecutionRef;
  commandId: string;
};

type ConfirmAction = {
  kind: 'terminate';
  execution: ExecutionSummary;
} | {
  kind: 'build-state';
  build: DeploymentBuild;
  state: string;
  commandId: string;
  expectedRevision: number;
} | {
  kind: 'rollout-policy';
  build: DeploymentBuild;
  workflowId: string;
  policy: Record<string, unknown>;
  commandId: string;
  expectedRevision: number;
};

type ScheduleActionEvidence = {
  scheduleId: string;
  commandId: string;
  action: 'pause' | 'resume' | 'trigger';
  expectedRevision: number;
  observedRevision: number | string;
  currentRevision?: number | string;
  receipt?: ScheduleWriteReceipt | ScheduleOccurrencesReceipt;
};

type PendingScheduleCommand = Omit<ScheduleActionEvidence, 'currentRevision' | 'receipt'>;

type PendingAdminCommand = {
  commandId: string;
  expectedRevision: number;
  build: DeploymentBuild;
  action: 'build-state' | 'rollout-policy';
};

export function App() {
  const [tokenInput, setTokenInput] = useState('');
  const [adminTokenInput, setAdminTokenInput] = useState('');
  const [namespace, setNamespace] = useState('');
  const [environment, setEnvironment] = useState('');
  const [organizationId, setOrganizationId] = useState('');
  const [projectId, setProjectId] = useState('');
  const [deploymentEnvironment, setDeploymentEnvironment] = useState('');
  const [consoleInfo, setConsoleInfo] = useState<ConsoleInfo | null>(null);
  const [contractNegotiation, setContractNegotiation] = useState<{ digest: string; version: string } | null>(null);
  const [session, setSession] = useState<Session | null>(null);
  const [activeView, setActiveView] = useState<'executions' | 'schedules' | 'operations'>('executions');
  const [executions, setExecutions] = useState<ExecutionSummary[]>([]);
  const [nextCursor, setNextCursor] = useState('');
  const [pageCursors, setPageCursors] = useState<string[]>(['']);
  const [statusFilter, setStatusFilter] = useState('');
  const [consistency, setConsistency] = useState<{
    indexedThrough?: number | string;
    readAt?: string;
    lagMs?: number | string;
  }>();
  const [hostInfo, setHostInfo] = useState<HostInfo | null>(null);
  const [pendingStatus, setPendingStatus] = useState<PendingExecutionStatus | null>(null);
  const [timelineNextToken, setTimelineNextToken] = useState('');
  const [schedules, setSchedules] = useState<ScheduleRecord[]>([]);
  const [scheduleNextCursor, setScheduleNextCursor] = useState('');
  const [scheduleCursors, setScheduleCursors] = useState<string[]>(['']);
  const [schedulePageLoaded, setSchedulePageLoaded] = useState(false);
  const [selectedSchedule, setSelectedSchedule] = useState<ScheduleRecord | null>(null);
  const [scheduleEvidence, setScheduleEvidence] = useState<ScheduleActionEvidence | null>(null);
  const [pendingScheduleCommand, setPendingScheduleCommand] =
    useState<PendingScheduleCommand | null>(null);
  const [selected, setSelected] = useState<ExecutionSummary | null>(null);
  const [timeline, setTimeline] = useState<TimelineEntry[]>([]);
  const [receipt, setReceipt] = useState<CommandReceipt | null>(null);
  const [pendingReceipt, setPendingReceipt] = useState<PendingReceipt | null>(null);
  const [workers, setWorkers] = useState<WorkerRecord[]>([]);
  const [workerNextToken, setWorkerNextToken] = useState('');
  const [workerPageTokens, setWorkerPageTokens] = useState<string[]>(['']);
  const [deployments, setDeployments] = useState<DeploymentBuild[]>([]);
  const [deploymentNextToken, setDeploymentNextToken] = useState('');
  const [deploymentPageTokens, setDeploymentPageTokens] = useState<string[]>(['']);
  const [operationsLoaded, setOperationsLoaded] = useState(false);
  const [selectedBuild, setSelectedBuild] = useState<DeploymentBuild | null>(null);
  const [buildTargetState, setBuildTargetState] = useState('draining');
  const [rolloutWorkflowId, setRolloutWorkflowId] = useState('');
  const [rolloutPolicyJson, setRolloutPolicyJson] = useState('{\n\n}');
  const [adminReceipt, setAdminReceipt] = useState<AdminReceipt | null>(null);
  const [pendingAdminCommand, setPendingAdminCommand] = useState<PendingAdminCommand | null>(null);
  const [retryNode, setRetryNode] = useState('');
  const [confirmAction, setConfirmAction] = useState<ConfirmAction | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');
  const dialogRef = useRef<HTMLDialogElement>(null);
  const keepRunningRef = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog) return;
    if (confirmAction && !dialog.open) {
      dialog.showModal();
      keepRunningRef.current?.focus();
    }
    if (!confirmAction && dialog.open) dialog.close();
  }, [confirmAction]);

  useEffect(() => {
    let active = true;
    void getConsoleInfo()
      .then((info) => {
        if (active) setConsoleInfo(info);
      })
      .catch(() => {
        if (active) setError('Console compatibility information is unavailable.');
      });
    return () => {
      active = false;
    };
  }, []);

  async function openSession(event: SubmitEvent) {
    event.preventDefault();
    setBusy(true);
    setError('');
    setNotice('');
    setSelected(null);
    setRetryNode('');
    setReceipt(null);
    setActiveView('executions');
    setSchedules([]);
    setSchedulePageLoaded(false);
    setSelectedSchedule(null);
    setScheduleEvidence(null);
    setPendingScheduleCommand(null);
    setContractNegotiation(null);
    const nextSession: Session = {
      token: tokenInput.trim(),
      adminToken: adminTokenInput.trim(),
      scope: { namespace: namespace.trim(), environment: environment.trim() },
      productScope: {
        organizationId: organizationId.trim(),
        projectId: projectId.trim(),
        environment: deploymentEnvironment.trim(),
      },
    };
    try {
      const runtimeInfo = consoleInfo ?? await getConsoleInfo();
      setConsoleInfo(runtimeInfo);
      const compatibility = await negotiateContract(nextSession, runtimeInfo);
      if (!compatibility.contractDigest) {
        throw new Error('The Host did not negotiate a contract bundle digest.');
      }
      const [page, info] = await Promise.all([
        queryExecutions(nextSession),
        getHostInfo(nextSession),
      ]);
      setSession(nextSession);
      setHostInfo(info);
      setContractNegotiation({
        digest: compatibility.contractDigest,
        version: compatibility.productVersion ?? runtimeInfo.contractVersion,
      });
      setExecutions(page.executions ?? []);
      setConsistency(page.consistency);
      setNextCursor(page.nextCursor ?? '');
      setPageCursors(['']);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function loadPage(cursor: string, status = statusFilter) {
    if (!session) return;
    setBusy(true);
    setError('');
    setNotice('');
    try {
      const page = await queryExecutions(session, cursor, status);
      setExecutions(page.executions ?? []);
      setConsistency(page.consistency);
      setNextCursor(page.nextCursor ?? '');
      setSelected(null);
      setTimeline([]);
      setTimelineNextToken('');
      setPendingStatus(null);
      setReceipt(null);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function applyFilter(event: SubmitEvent) {
    event.preventDefault();
    setPageCursors(['']);
    await loadPage('', statusFilter);
  }

  async function loadSchedules(cursor: string, cursorStack?: string[]) {
    if (!session) return;
    setBusy(true);
    setError('');
    setNotice('');
    try {
      const page = await listSchedules(session, cursor);
      setSchedules(page.schedules ?? []);
      setScheduleNextCursor(page.nextCursor ?? '');
      setScheduleCursors(cursorStack ?? (cursor ? [...scheduleCursors, cursor] : ['']));
      setSchedulePageLoaded(true);
      setSelectedSchedule(null);
      setScheduleEvidence(null);
      setPendingScheduleCommand(null);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function openSchedules() {
    setActiveView('schedules');
    if (!schedulePageLoaded) await loadSchedules('');
  }

  async function loadOperations() {
    if (!session) return;
    if (!session.adminToken) {
      setError('Connect with a Host admin bearer token to view workers and deployments.');
      return;
    }
    if (!session.productScope.organizationId || !session.productScope.projectId || !session.productScope.environment) {
      setError('Enter an organization, project, and deployment environment before opening deployments.');
      return;
    }
    setBusy(true);
    setError('');
    setNotice('');
    try {
      const [workerPage, deploymentPage] = await Promise.all([
        listWorkers(session),
        listDeployments(session),
      ]);
      setWorkers(workerPage.items ?? []);
      setWorkerNextToken(workerPage.nextPageToken ?? '');
      setWorkerPageTokens(['']);
      setDeployments(deploymentPage.builds ?? []);
      setDeploymentNextToken(deploymentPage.nextPageToken ?? '');
      setDeploymentPageTokens(['']);
      setOperationsLoaded(true);
      setSelectedBuild(null);
      setAdminReceipt(null);
      setPendingAdminCommand(null);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function openOperations() {
    setActiveView('operations');
    if (!operationsLoaded) await loadOperations();
  }

  async function loadWorkerPage(pageToken: string, tokens: string[]) {
    if (!session) return;
    setBusy(true);
    setError('');
    try {
      const page = await listWorkers(session, pageToken);
      setWorkers(page.items ?? []);
      setWorkerNextToken(page.nextPageToken ?? '');
      setWorkerPageTokens(tokens);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function loadDeploymentPage(pageToken: string, tokens: string[]) {
    if (!session) return;
    setBusy(true);
    setError('');
    try {
      const page = await listDeployments(session, pageToken);
      setDeployments(page.builds ?? []);
      setDeploymentNextToken(page.nextPageToken ?? '');
      setDeploymentPageTokens(tokens);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function nextWorkerPage() {
    if (workerNextToken) await loadWorkerPage(workerNextToken, [...workerPageTokens, workerNextToken]);
  }

  async function previousWorkerPage() {
    if (workerPageTokens.length < 2) return;
    const tokens = workerPageTokens.slice(0, -1);
    await loadWorkerPage(tokens.at(-1) ?? '', tokens);
  }

  async function nextDeploymentPage() {
    if (deploymentNextToken) {
      await loadDeploymentPage(deploymentNextToken, [...deploymentPageTokens, deploymentNextToken]);
    }
  }

  async function previousDeploymentPage() {
    if (deploymentPageTokens.length < 2) return;
    const tokens = deploymentPageTokens.slice(0, -1);
    await loadDeploymentPage(tokens.at(-1) ?? '', tokens);
  }

  async function selectBuild(build: DeploymentBuild) {
    if (!session) return;
    setBusy(true);
    setError('');
    setAdminReceipt(null);
    setPendingAdminCommand(null);
    try {
      const current = await getDeployment(session, build.deployment);
      const latest = current.builds?.find((item) => item.buildId === build.buildId) ?? build;
      setSelectedBuild(latest);
      setBuildTargetState(latest.state === 'ready' ? 'draining' : 'ready');
      setRolloutWorkflowId(latest.workflows[0]?.workflowId ?? '');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  function beginBuildStateChange() {
    if (!selectedBuild) return;
    const expectedRevision = numericRevision(selectedBuild.revision);
    if (expectedRevision === null) {
      setError('The Host did not return a usable deployment revision.');
      return;
    }
    setConfirmAction({
      kind: 'build-state',
      build: selectedBuild,
      state: buildTargetState,
      commandId: crypto.randomUUID(),
      expectedRevision,
    });
  }

  function beginRolloutPolicyChange() {
    if (!selectedBuild || !rolloutWorkflowId.trim()) {
      setError('Choose a workflow before changing rollout policy.');
      return;
    }
    const expectedRevision = numericRevision(selectedBuild.revision);
    if (expectedRevision === null) {
      setError('The Host did not return a usable deployment revision.');
      return;
    }
    let policy: unknown;
    try {
      policy = JSON.parse(rolloutPolicyJson);
    } catch {
      setError('Rollout policy must be valid JSON.');
      return;
    }
    if (!isRecord(policy)) {
      setError('Rollout policy must be a JSON object.');
      return;
    }
    setConfirmAction({
      kind: 'rollout-policy',
      build: selectedBuild,
      workflowId: rolloutWorkflowId.trim(),
      policy,
      commandId: crypto.randomUUID(),
      expectedRevision,
    });
  }

  async function performAdminMutation(action: Extract<ConfirmAction, { kind: 'build-state' | 'rollout-policy' }>) {
    if (!session) return;
    const pending: PendingAdminCommand = {
      commandId: action.commandId,
      expectedRevision: action.expectedRevision,
      build: action.build,
      action: action.kind,
    };
    setBusy(true);
    setError('');
    setNotice('');
    setAdminReceipt(null);
    setPendingAdminCommand(pending);
    try {
      const receipt = action.kind === 'build-state'
        ? await changeBuildState(
          session,
          action.build,
          action.state,
          action.expectedRevision,
          action.commandId,
        )
        : await changeRolloutPolicy(
          session,
          action.workflowId,
          action.policy,
          action.expectedRevision,
          action.commandId,
        );
      setAdminReceipt(receipt);
      setPendingAdminCommand(null);
      setNotice('The Host returned a durable deployment receipt.');
      const current = await getDeployment(session, action.build.deployment);
      const latest = current.builds?.find((item) => item.buildId === action.build.buildId);
      if (latest) {
        setSelectedBuild(latest);
        setDeployments((previous) => previous.map((item) =>
          item.buildId === latest.buildId && item.deployment === latest.deployment ? latest : item,
        ));
      }
    } catch (cause) {
      if (isUncertain(cause)) {
        setNotice('The result is uncertain. Check this command receipt before taking another deployment action.');
      } else {
        setPendingAdminCommand(null);
        setError(errorMessage(cause));
      }
    } finally {
      setBusy(false);
    }
  }

  async function checkAdminReceipt() {
    if (!session || !pendingAdminCommand) return;
    setBusy(true);
    setError('');
    try {
      const receipt = await getAdminReceipt(session, pendingAdminCommand.commandId);
      setAdminReceipt(receipt);
      setPendingAdminCommand(null);
      setNotice('The deployment receipt was recovered from the Host.');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function selectSchedule(schedule: ScheduleRecord) {
    if (!session) return;
    setBusy(true);
    setError('');
    setNotice('');
    setScheduleEvidence(null);
    setPendingScheduleCommand(null);
    try {
      const current = await getSchedule(session, schedule.scheduleId);
      setSelectedSchedule(current);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function performScheduleAction(action: 'pause' | 'resume' | 'trigger') {
    if (!session || !selectedSchedule) return;
    const expectedRevision = numericRevision(selectedSchedule.revision);
    if (expectedRevision === null) {
      setError('The Host did not return a usable schedule revision.');
      return;
    }
    const pending: PendingScheduleCommand = {
      scheduleId: selectedSchedule.scheduleId,
      commandId: crypto.randomUUID(),
      action,
      expectedRevision,
      observedRevision: selectedSchedule.revision,
    };
    setBusy(true);
    setError('');
    setNotice('');
    setScheduleEvidence(null);
    setPendingScheduleCommand(null);

    let mutationReceipt: ScheduleWriteReceipt | ScheduleOccurrencesReceipt;
    try {
      mutationReceipt = action === 'trigger'
        ? await triggerSchedule(
          session,
          pending.scheduleId,
          expectedRevision,
          pending.commandId,
          crypto.randomUUID(),
        )
        : await changeScheduleState(
          session,
          pending.scheduleId,
          expectedRevision,
          pending.commandId,
          action,
        );
    } catch (cause) {
      if (isUncertain(cause)) {
        setPendingScheduleCommand(pending);
        setNotice('The result is uncertain. Query this schedule receipt before taking another action.');
      } else {
        setError(errorMessage(cause));
      }
      setBusy(false);
      return;
    }

    setScheduleEvidence({
      ...pending,
      currentRevision: 'revision' in mutationReceipt ? mutationReceipt.revision : undefined,
      receipt: mutationReceipt,
    });
    setNotice('The Host returned a schedule receipt.');
    try {
      const current = await getSchedule(session, pending.scheduleId);
      setSelectedSchedule(current);
      setSchedules((previous) => previous.map((item) =>
        item.scheduleId === current.scheduleId ? current : item,
      ));
      setScheduleEvidence((previous) => previous
        ? { ...previous, currentRevision: current.revision }
        : previous);
    } catch (cause) {
      setError(`The schedule receipt was returned, but its current state could not be refreshed: ${errorMessage(cause)}`);
    } finally {
      setBusy(false);
    }
  }

  async function refreshUncertainSchedule() {
    if (!session || !pendingScheduleCommand) return;
    setBusy(true);
    setError('');
    try {
      const current = await getSchedule(session, pendingScheduleCommand.scheduleId);
      setSelectedSchedule(current);
      setSchedules((previous) => previous.map((item) =>
        item.scheduleId === current.scheduleId ? current : item,
      ));
      setScheduleEvidence({ ...pendingScheduleCommand, currentRevision: current.revision });
      setPendingScheduleCommand(null);
      setNotice('Current schedule state was refreshed. The Host did not provide a command receipt.');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function checkScheduleReceipt() {
    if (!session || !pendingScheduleCommand) return;
    setBusy(true);
    setError('');
    try {
      const result = await getScheduleReceipt(
        session,
        pendingScheduleCommand.scheduleId,
        pendingScheduleCommand.commandId,
        pendingScheduleCommand.action === 'trigger' ? 2 : 1,
      );
      const receipt = result.receipt?.writeReceipt
        ?? result.receipt?.occurrencesReceipt
        ?? result.writeReceipt
        ?? result.occurrencesReceipt;
      if (!receipt) {
        setError('The Host did not return a schedule receipt for this command. Refresh current state before another action.');
        return;
      }
      const current = await getSchedule(session, pendingScheduleCommand.scheduleId);
      setSelectedSchedule(current);
      setSchedules((previous) => previous.map((item) =>
        item.scheduleId === current.scheduleId ? current : item,
      ));
      setScheduleEvidence({
        ...pendingScheduleCommand,
        currentRevision: current.revision,
        receipt,
      });
      setPendingScheduleCommand(null);
      setNotice('The schedule receipt was recovered from the Host.');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function nextSchedulePage() {
    if (!scheduleNextCursor) return;
    await loadSchedules(scheduleNextCursor, [...scheduleCursors, scheduleNextCursor]);
  }

  async function previousSchedulePage() {
    if (scheduleCursors.length < 2) return;
    const cursors = scheduleCursors.slice(0, -1);
    const previousCursor = cursors.at(-1) ?? '';
    await loadSchedules(previousCursor, cursors);
  }

  async function selectExecution(execution: ExecutionSummary, clearReceipt = true) {
    if (!session || !execution.execution) return;
    setBusy(true);
    setError('');
    if (clearReceipt) setReceipt(null);
    try {
      const [detail, timelinePage, executionStatus] = await Promise.all([
        getExecution(session, execution.execution),
        listTimeline(session, execution.execution),
        getPendingExecutionStatus(session, execution.execution).catch(() => null),
      ]);
      setSelected(detail.summary ?? execution);
      setRetryNode('');
      setTimeline(timelinePage.entries ?? []);
      setTimelineNextToken(timelinePage.nextPageToken ?? '');
      setPendingStatus(executionStatus);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function nextTimelinePage() {
    if (!session || !selected?.execution || !timelineNextToken) return;
    setBusy(true);
    setError('');
    try {
      const page = await listTimeline(session, selected.execution, timelineNextToken);
      setTimeline((previous) => [...previous, ...(page.entries ?? [])]);
      setTimelineNextToken(page.nextPageToken ?? '');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function beginControl(action: ControlAction) {
    if (!selected) return;
    if (action === 'terminate') {
      setConfirmAction({ kind: 'terminate', execution: selected });
      return;
    }
    await performControl(selected, action);
  }

  async function performControl(
    executionSummary: ExecutionSummary,
    action: ControlAction,
  ) {
    if (!session || !executionSummary.execution) return;
    const expectedRevision = numericRevision(executionSummary.revision);
    if (expectedRevision === null) {
      setError('The Host did not return a usable execution revision.');
      return;
    }
    const commandId = crypto.randomUUID();
    const receiptQuery = { execution: executionSummary.execution, commandId };
    setBusy(true);
    setError('');
    setNotice('');
    setReceipt(null);
    setPendingReceipt(receiptQuery);
    try {
      const nextReceipt = await submitControl(
        session,
        executionSummary.execution,
        expectedRevision,
        commandId,
        action,
      );
      setReceipt({
        ...nextReceipt,
        expectedRevision,
        observedRevision: executionSummary.revision,
      });
      setPendingReceipt(null);
      setNotice('The Host returned a control receipt.');
      await selectExecution(executionSummary, false);
      const page = await queryExecutions(session, pageCursors.at(-1) ?? '', statusFilter);
      setExecutions(page.executions ?? []);
      setConsistency(page.consistency);
      setNextCursor(page.nextCursor ?? '');
    } catch (cause) {
      if (isUncertain(cause)) {
        setNotice('The result is uncertain. Check the receipt before taking another action.');
      } else {
        setPendingReceipt(null);
        setError(errorMessage(cause));
      }
    } finally {
      setBusy(false);
    }
  }

  async function checkReceipt() {
    if (!session || !pendingReceipt) return;
    setBusy(true);
    setError('');
    try {
      const nextReceipt = await getControlReceipt(
        session,
        pendingReceipt.execution,
        pendingReceipt.commandId,
      );
      setReceipt(nextReceipt);
      setNotice('The receipt was recovered from the Host.');
      setPendingReceipt(null);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  async function nextPage() {
    if (!nextCursor) return;
    const cursor = nextCursor;
    setPageCursors((previous) => [...previous, cursor]);
    await loadPage(cursor);
  }

  async function previousPage() {
    if (pageCursors.length < 2) return;
    const cursors = pageCursors.slice(0, -1);
    setPageCursors(cursors);
    await loadPage(cursors.at(-1) ?? '');
  }

  function disconnect() {
    setSession(null);
    setHostInfo(null);
    setActiveView('executions');
    setTokenInput('');
    setExecutions([]);
    setSchedules([]);
    setSchedulePageLoaded(false);
    setScheduleCursors(['']);
    setScheduleNextCursor('');
    setSelectedSchedule(null);
    setScheduleEvidence(null);
    setPendingScheduleCommand(null);
    setSelected(null);
    setTimeline([]);
    setTimelineNextToken('');
    setPendingStatus(null);
    setReceipt(null);
    setPendingReceipt(null);
    setWorkers([]);
    setWorkerNextToken('');
    setWorkerPageTokens(['']);
    setDeployments([]);
    setDeploymentNextToken('');
    setDeploymentPageTokens(['']);
    setOperationsLoaded(false);
    setSelectedBuild(null);
    setAdminReceipt(null);
    setPendingAdminCommand(null);
    setConsistency(undefined);
    setError('');
    setNotice('');
  }

  const selectedRevision = selected ? numericRevision(selected.revision) : null;
  const currentScope = session ? scopeLabel(session.scope) : '';
  const lagMs = consistency ? numericRevision(consistency.lagMs) : null;

  return (
    <main class="page-shell">
      <header class="topbar">
        <div class="brand-lockup">
          <span aria-hidden="true" class="brand-mark">F</span>
          <div>
            <p class="eyebrow">FLEKTOR OPERATIONS</p>
            <h1>Console</h1>
          </div>
        </div>
        {session ? (
          <div class="session-actions">
            <span class="scope-chip" aria-label={`Current scope ${currentScope}`}>
              {currentScope}
            </span>
            <button class="button button-quiet" type="button" onClick={disconnect}>
              Disconnect
            </button>
          </div>
        ) : (
          <span class="optional-badge">Optional Host artifact</span>
        )}
      </header>

      <section class="page-intro" aria-labelledby="page-title">
        <div>
          <p class="eyebrow">DURABLE WORKFLOWS</p>
          <h2 id="page-title">
            {activeView === 'schedules'
              ? 'Schedule control'
              : activeView === 'operations' ? 'Host operations' : 'Execution control'}
          </h2>
          <p class="intro-copy">
            {activeView === 'schedules'
              ? 'Inspect schedules and send revision-guarded actions through the Host.'
              : activeView === 'operations'
                ? 'Review workers and deployments, then confirm revision-guarded deployment changes.'
                : 'Inspect a scoped view of executions and send guarded control commands through the Host.'}
          </p>
        </div>
        <div class="host-state-card" aria-label="Host operations status">
          <span class="status-dot" aria-hidden="true" />
          <div>
            <p class="eyebrow">AUTHORITY</p>
            <p class="host-state-title">Host decides access</p>
            {hostInfo && (
              <p class="host-version">
                Host {hostInfo.descriptor?.version || hostInfo.version || 'version unavailable'} ·{' '}
                {hostInfo.protocol || 'protocol unavailable'}
              </p>
            )}
            {contractNegotiation && (
              <p class="host-version">
                Contract {contractNegotiation.version} · {contractNegotiation.digest}
              </p>
            )}
          </div>
        </div>
      </section>

      {error && (
        <div class="notice notice-error" role="alert">
          <span class="notice-symbol" aria-hidden="true">!</span>
          <p>{error}</p>
        </div>
      )}
      {notice && (
        <div class="notice notice-info" role="status" aria-live="polite">
          <span class="notice-symbol" aria-hidden="true">i</span>
          <p>{notice}</p>
          {pendingReceipt && (
            <button class="button button-quiet" type="button" disabled={busy} onClick={checkReceipt}>
              Check receipt
            </button>
          )}
          {pendingScheduleCommand && (
            <button class="button button-quiet" type="button" disabled={busy} onClick={refreshUncertainSchedule}>
              Refresh schedule state
            </button>
          )}
        </div>
      )}

      {session && (
        <nav class="view-switch" aria-label="Console views">
          <button
            class={activeView === 'executions' ? 'view-switch-active' : ''}
            type="button"
            aria-pressed={activeView === 'executions'}
            onClick={() => setActiveView('executions')}
          >
            Executions
          </button>
          <button
            class={activeView === 'schedules' ? 'view-switch-active' : ''}
            type="button"
            aria-pressed={activeView === 'schedules'}
            onClick={() => void openSchedules()}
          >
            Schedules
          </button>
          {consoleInfo?.adminEnabled && (
            <button
              class={activeView === 'operations' ? 'view-switch-active' : ''}
              type="button"
              aria-pressed={activeView === 'operations'}
              onClick={() => void openOperations()}
            >
              Workers & deployments
            </button>
          )}
        </nav>
      )}

      {!session ? (
        <section class="connect-card" aria-labelledby="connect-heading">
          <div class="section-heading">
            <div>
              <p class="eyebrow">NEW SESSION</p>
              <h3 id="connect-heading">Connect to a Host scope</h3>
            </div>
            <span class="step-number" aria-hidden="true">01</span>
          </div>
          <p class="section-copy">
            Your bearer is held in memory for this page session and sent only to this console.
            The Host authenticates and authorizes every request.
          </p>
          <form class="connect-form" onSubmit={openSession}>
            <label class="field field-wide">
              <span>Bearer token</span>
              <input
                autoComplete="off"
                name="bearer"
                type="password"
                required
                value={tokenInput}
                onInput={(event) => setTokenInput(event.currentTarget.value)}
              />
            </label>
            <label class="field">
              <span>Namespace</span>
              <input
                autoComplete="off"
                name="namespace"
                required
                value={namespace}
                onInput={(event) => setNamespace(event.currentTarget.value)}
              />
            </label>
            <label class="field">
              <span>Environment</span>
              <input
                autoComplete="off"
                name="environment"
                required
                value={environment}
                onInput={(event) => setEnvironment(event.currentTarget.value)}
              />
            </label>
            {consoleInfo?.adminEnabled && (
              <>
                <label class="field field-wide">
                  <span>Host admin bearer token</span>
                  <input
                    autoComplete="off"
                    name="admin-bearer"
                    type="password"
                    value={adminTokenInput}
                    onInput={(event) => setAdminTokenInput(event.currentTarget.value)}
                  />
                </label>
                <label class="field">
                  <span>Organization ID</span>
                  <input
                    autoComplete="off"
                    name="organization-id"
                    value={organizationId}
                    onInput={(event) => setOrganizationId(event.currentTarget.value)}
                  />
                </label>
                <label class="field">
                  <span>Project ID</span>
                  <input
                    autoComplete="off"
                    name="project-id"
                    value={projectId}
                    onInput={(event) => setProjectId(event.currentTarget.value)}
                  />
                </label>
                <label class="field">
                  <span>Deployment environment</span>
                  <input
                    autoComplete="off"
                    name="deployment-environment"
                    value={deploymentEnvironment}
                    onInput={(event) => setDeploymentEnvironment(event.currentTarget.value)}
                  />
                </label>
              </>
            )}
            <div class="form-actions">
              <button class="button button-primary" type="submit" disabled={busy || !consoleInfo}>
                {busy ? 'Connecting…' : consoleInfo ? 'Connect to Host' : 'Loading compatibility…'}
                <span aria-hidden="true">→</span>
              </button>
              <p class="form-hint">No token is written to browser storage.</p>
            </div>
          </form>
        </section>
      ) : activeView === 'schedules' ? (
        <div class="schedule-workspace">
          <section class="panel schedules-panel" aria-labelledby="schedules-heading">
            <div class="section-heading">
              <div>
                <p class="eyebrow">SCOPED SCHEDULES</p>
                <h3 id="schedules-heading">Schedules</h3>
              </div>
              <span class="count-badge">{schedules.length} rows</span>
            </div>
            <div
              aria-describedby="schedule-table-scroll-help"
              aria-label="Schedule results"
              class="table-scroll"
              role="region"
              tabIndex={0}
            >
              <span class="sr-only" id="schedule-table-scroll-help">
                This table may scroll horizontally. Focus this region and use the arrow keys to view all columns.
              </span>
              <table>
                <caption class="sr-only">Schedule results for {currentScope}</caption>
                <thead>
                  <tr>
                    <th scope="col">Schedule</th>
                    <th scope="col">Status</th>
                    <th scope="col">Revision</th>
                    <th scope="col">Next run</th>
                    <th scope="col"><span class="sr-only">Open details</span></th>
                  </tr>
                </thead>
                <tbody>
                  {schedules.map((schedule) => (
                    <tr
                      class={selectedSchedule?.scheduleId === schedule.scheduleId ? 'selected-row' : ''}
                      key={`${schedule.scheduleId}-${schedule.revision}`}
                    >
                      <td>
                        <span class="workflow-name">{schedule.scheduleId}</span>
                        <span class="run-id">{schedule.workflowId} · {schedule.workflowVersion}</span>
                      </td>
                      <td><StatusPill status={scheduleStatusLabel(schedule.status)} /></td>
                      <td class="revision-cell">{schedule.revision}</td>
                      <td>{schedule.nextRunAt || '—'}</td>
                      <td class="row-action-cell">
                        <button
                          aria-label={`Open schedule ${schedule.scheduleId}`}
                          class="icon-button"
                          type="button"
                          disabled={busy}
                          onClick={() => selectSchedule(schedule)}
                        >
                          <span aria-hidden="true">↗</span>
                        </button>
                      </td>
                    </tr>
                  ))}
                  {schedules.length === 0 && (
                    <tr><td class="empty-cell" colSpan={5}>No schedules are visible in this scope.</td></tr>
                  )}
                </tbody>
              </table>
            </div>
            <div class="pagination-row">
              <button
                class="button button-quiet"
                type="button"
                disabled={busy || scheduleCursors.length < 2}
                onClick={previousSchedulePage}
              >
                Previous
              </button>
              <span>Page {scheduleCursors.length}</span>
              <button
                class="button button-quiet"
                type="button"
                disabled={busy || !scheduleNextCursor}
                onClick={nextSchedulePage}
              >
                Next page <span aria-hidden="true">→</span>
              </button>
            </div>
          </section>

          <section class="panel schedule-detail-panel" aria-labelledby="schedule-detail-heading">
            <div class="section-heading">
              <div>
                <p class="eyebrow">SCOPED DETAIL</p>
                <h3 id="schedule-detail-heading">
                  {selectedSchedule ? 'Schedule detail' : 'Select a schedule'}
                </h3>
              </div>
              {selectedSchedule && <span class="revision-chip">rev {selectedSchedule.revision}</span>}
            </div>
            {selectedSchedule ? (
              <>
                <div class="detail-identity">
                  <p class="workflow-name">{selectedSchedule.scheduleId}</p>
                  <p class="run-id">
                    {selectedSchedule.workflowId} · {selectedSchedule.workflowVersion}
                  </p>
                  <StatusPill status={scheduleStatusLabel(selectedSchedule.status)} />
                </div>
                <dl class="metadata-grid">
                  <div><dt>Scope</dt><dd>{currentScope}</dd></div>
                  <div><dt>Observed revision</dt><dd>{selectedSchedule.revision}</dd></div>
                  <div><dt>Next run</dt><dd>{selectedSchedule.nextRunAt || '—'}</dd></div>
                  <div><dt>Last occurrence</dt><dd>{selectedSchedule.lastOccurrenceAt || '—'}</dd></div>
                  <div><dt>Authorization</dt><dd>Host authorized; principal not returned</dd></div>
                </dl>
                <div class="control-box">
                  <div class="control-copy">
                    <p class="eyebrow">SCHEDULE CONTROL</p>
                    <p>Each action uses the observed revision and a unique command ID.</p>
                  </div>
                  <div class="control-actions">
                    {scheduleStatusLabel(selectedSchedule.status) === 'active' && (
                      <button
                        class="button button-secondary"
                        type="button"
                        disabled={busy || pendingScheduleCommand !== null}
                        onClick={() => performScheduleAction('pause')}
                      >
                        Pause schedule
                      </button>
                    )}
                    {scheduleStatusLabel(selectedSchedule.status) === 'paused' && (
                      <button
                        class="button button-secondary"
                        type="button"
                        disabled={busy || pendingScheduleCommand !== null}
                        onClick={() => performScheduleAction('resume')}
                      >
                        Resume schedule
                      </button>
                    )}
                    {['active', 'paused'].includes(scheduleStatusLabel(selectedSchedule.status)) && (
                      <button
                        class="button button-secondary"
                        type="button"
                        disabled={busy || pendingScheduleCommand !== null}
                        onClick={() => performScheduleAction('trigger')}
                      >
                        Trigger once
                      </button>
                    )}
                  </div>
                </div>
                {scheduleEvidence && (
                  <ScheduleEvidenceView evidence={scheduleEvidence} scope={currentScope} />
                )}
                {pendingScheduleCommand && (
                  <div class="receipt-pending" role="status">
                    <p class="eyebrow">OUTCOME UNCERTAIN</p>
                    <p>
                      Command <code>{pendingScheduleCommand.commandId}</code> may have completed.
                    </p>
                    <p>Recover the durable receipt before taking another action.</p>
                    <button
                      class="button button-secondary"
                      type="button"
                      disabled={busy}
                      onClick={checkScheduleReceipt}
                    >
                      Check schedule receipt
                    </button>
                    <button
                      class="button button-quiet"
                      type="button"
                      disabled={busy}
                      onClick={refreshUncertainSchedule}
                    >
                      Refresh schedule state
                    </button>
                  </div>
                )}
              </>
            ) : (
              <div class="empty-detail empty-selection">
                <span class="empty-icon" aria-hidden="true">⌕</span>
                <p>Choose a schedule to inspect its scoped state and controls.</p>
              </div>
            )}
          </section>
        </div>
      ) : activeView === 'operations' ? (
        <div class="operations-workspace">
          <section class="panel" aria-labelledby="workers-heading">
            <div class="section-heading">
              <h3 id="workers-heading">Workers</h3>
              <span class="count-badge">{workers.length} rows</span>
            </div>
            <div class="table-scroll" role="region" aria-label="Worker results" tabIndex={0}>
              <table>
                <caption class="sr-only">Host worker results</caption>
                <thead>
                  <tr>
                    <th scope="col">Worker</th>
                    <th scope="col">Build</th>
                    <th scope="col">State</th>
                    <th scope="col">Slots</th>
                    <th scope="col">Active leases</th>
                    <th scope="col">Last seen</th>
                  </tr>
                </thead>
                <tbody>
                  {workers.map((worker) => (
                    <tr key={`${worker.workerId}-${worker.generation}`}>
                      <td><span class="workflow-name">{worker.workerId}</span><span class="run-id">Generation {worker.generation}</span></td>
                      <td>{worker.buildId || '—'}</td>
                      <td><StatusPill status={worker.draining ? 'draining' : 'active'} /></td>
                      <td>{worker.availableSlots}</td>
                      <td>{worker.activeLeases}</td>
                      <td>{worker.lastSeen || '—'}</td>
                    </tr>
                  ))}
                  {workers.length === 0 && (
                    <tr><td class="empty-cell" colSpan={6}>No workers were returned for this Host.</td></tr>
                  )}
                </tbody>
              </table>
            </div>
            <div class="pagination-row">
              <button class="button button-quiet" type="button" disabled={busy || workerPageTokens.length < 2} onClick={previousWorkerPage}>Previous</button>
              <span>Page {workerPageTokens.length}</span>
              <button class="button button-quiet" type="button" disabled={busy || !workerNextToken} onClick={nextWorkerPage}>Next page <span aria-hidden="true">→</span></button>
            </div>
          </section>

          <section class="panel" aria-labelledby="deployments-heading">
            <div class="section-heading">
              <h3 id="deployments-heading">Deployments</h3>
              <span class="count-badge">{deployments.length} builds</span>
            </div>
            <p class="section-copy deployment-scope-copy">
              {session ? deploymentScopeLabel(session.productScope) : ''}
            </p>
            <div class="table-scroll" role="region" aria-label="Deployment results" tabIndex={0}>
              <table>
                <caption class="sr-only">Deployment builds for the selected product scope</caption>
                <thead>
                  <tr>
                    <th scope="col">Deployment</th>
                    <th scope="col">Build</th>
                    <th scope="col">State</th>
                    <th scope="col">Revision</th>
                    <th scope="col">Workers</th>
                    <th scope="col"><span class="sr-only">Open details</span></th>
                  </tr>
                </thead>
                <tbody>
                  {deployments.map((build) => (
                    <tr class={selectedBuild?.buildId === build.buildId ? 'selected-row' : ''} key={`${build.deployment}-${build.buildId}`}>
                      <td>{build.deployment}</td>
                      <td><code>{build.buildId}</code></td>
                      <td><StatusPill status={build.state} /></td>
                      <td class="revision-cell">{build.revision}</td>
                      <td>{build.connectedWorkers}</td>
                      <td class="row-action-cell">
                        <button
                          aria-label={`Open build ${build.buildId}`}
                          class="icon-button"
                          type="button"
                          disabled={busy}
                          onClick={() => void selectBuild(build)}
                        >
                          <span aria-hidden="true">↗</span>
                        </button>
                      </td>
                    </tr>
                  ))}
                  {deployments.length === 0 && (
                    <tr><td class="empty-cell" colSpan={6}>No deployment builds were returned for this scope.</td></tr>
                  )}
                </tbody>
              </table>
            </div>
            <div class="pagination-row">
              <button class="button button-quiet" type="button" disabled={busy || deploymentPageTokens.length < 2} onClick={previousDeploymentPage}>Previous</button>
              <span>Page {deploymentPageTokens.length}</span>
              <button class="button button-quiet" type="button" disabled={busy || !deploymentNextToken} onClick={nextDeploymentPage}>Next page <span aria-hidden="true">→</span></button>
            </div>
          </section>

          {selectedBuild && (
            <section class="panel deployment-detail" aria-labelledby="deployment-detail-heading">
              <div class="section-heading">
                <div>
                  <h3 id="deployment-detail-heading">Deployment build detail</h3>
                  <p class="section-copy">{selectedBuild.deployment} · {selectedBuild.buildId}</p>
                </div>
                <span class="revision-chip">rev {selectedBuild.revision}</span>
              </div>
              <dl class="metadata-grid">
                <div><dt>Scope</dt><dd>{session ? deploymentScopeLabel(session.productScope) : ''}</dd></div>
                <div><dt>Observed revision</dt><dd>{selectedBuild.revision}</dd></div>
                <div><dt>Contract digest</dt><dd><code>{selectedBuild.contractDigest || '—'}</code></dd></div>
                <div><dt>Connected workers</dt><dd>{selectedBuild.connectedWorkers}</dd></div>
                <div><dt>Protocol majors</dt><dd>{selectedBuild.protocolMinMajor}–{selectedBuild.protocolMaxExclusiveMajor}</dd></div>
                <div><dt>Capabilities</dt><dd>{selectedBuild.capabilities.join(', ') || '—'}</dd></div>
              </dl>
              <div class="deployment-actions">
                <section class="deployment-action-group" aria-labelledby="build-state-heading">
                  <h4 id="build-state-heading">Build state</h4>
                  <p>Use the observed revision. The Host validates allowed state transitions.</p>
                  <div class="deployment-form-row">
                    <label class="field">
                      <span>Target state</span>
                      <select value={buildTargetState} onChange={(event) => setBuildTargetState(event.currentTarget.value)}>
                        <option value="ready">Ready</option>
                        <option value="draining">Draining</option>
                        <option value="retired">Retired</option>
                      </select>
                    </label>
                    <button class="button button-secondary" type="button" disabled={busy || pendingAdminCommand !== null} onClick={beginBuildStateChange}>Change build state</button>
                  </div>
                </section>
                <section class="deployment-action-group" aria-labelledby="rollout-policy-heading">
                  <h4 id="rollout-policy-heading">Rollout policy</h4>
                  <p>Submit a Host policy as JSON for one workflow.</p>
                  <div class="deployment-form-row">
                    <label class="field">
                      <span>Workflow ID</span>
                      <input value={rolloutWorkflowId} onInput={(event) => setRolloutWorkflowId(event.currentTarget.value)} />
                    </label>
                    <label class="field policy-field">
                      <span>Policy JSON</span>
                      <textarea rows={5} value={rolloutPolicyJson} onInput={(event) => setRolloutPolicyJson(event.currentTarget.value)} />
                    </label>
                    <button class="button button-secondary" type="button" disabled={busy || pendingAdminCommand !== null} onClick={beginRolloutPolicyChange}>Change rollout policy</button>
                  </div>
                </section>
              </div>
              {adminReceipt && <AdminReceiptView receipt={adminReceipt} scope={session ? deploymentScopeLabel(session.productScope) : ''} />}
              {pendingAdminCommand && (
                <div class="receipt-pending" role="status">
                  <p class="eyebrow">OUTCOME UNCERTAIN</p>
                  <p>Command <code>{pendingAdminCommand.commandId}</code> may have completed.</p>
                  <p>Query the durable Host receipt before taking another deployment action.</p>
                  <button class="button button-secondary" type="button" disabled={busy} onClick={checkAdminReceipt}>Check deployment receipt</button>
                </div>
              )}
            </section>
          )}
        </div>
      ) : (
        <div class="workspace-grid">
          <section class="panel executions-panel" aria-labelledby="executions-heading">
            <div class="section-heading">
              <div>
                <p class="eyebrow">LIVE INDEX</p>
                <h3 id="executions-heading">Executions</h3>
              </div>
              <span class="count-badge">{executions.length} rows</span>
            </div>

            <form class="filter-row" onSubmit={applyFilter}>
              <label class="field filter-field">
                <span>Status filter</span>
                <select
                  value={statusFilter}
                  onChange={(event) => setStatusFilter(event.currentTarget.value)}
                >
                  <option value="">All statuses</option>
                  <option value="RUNNING">Running</option>
                  <option value="PAUSED">Paused</option>
                  <option value="WAITING">Waiting</option>
                  <option value="SUCCEEDED">Succeeded</option>
                  <option value="FAILED">Failed</option>
                </select>
              </label>
              <button class="button button-secondary" type="submit" disabled={busy}>
                Apply filter
              </button>
            </form>

            <div class="visibility-line" role="status">
              <span class="visibility-mark" aria-hidden="true">◷</span>
              {consistency ? (
                <span>
                  Indexed through <strong>{consistency.indexedThrough ?? '—'}</strong>
                  {lagMs !== null && (
                    <span class={lagMs > 5_000 ? 'lag-value lag-warning' : 'lag-value'}>
                      {lagMs > 5_000 ? 'Lag warning' : 'Lag'} {lagMs} ms
                    </span>
                  )}
                </span>
              ) : (
                <span>Visibility consistency not provided</span>
              )}
            </div>

            <div
              aria-describedby="execution-table-scroll-help"
              aria-label="Execution results"
              class="table-scroll"
              role="region"
              tabIndex={0}
            >
              <span class="sr-only" id="execution-table-scroll-help">
                This table may scroll horizontally. Focus this region and use the arrow keys to view all columns.
              </span>
              <table>
                <caption class="sr-only">Execution results for {currentScope}</caption>
                <thead>
                  <tr>
                    <th scope="col">Workflow</th>
                    <th scope="col">Status</th>
                    <th scope="col">Revision</th>
                    <th scope="col"><span class="sr-only">Open details</span></th>
                  </tr>
                </thead>
                <tbody>
                  {executions.map((execution) => {
                    const id = execution.execution?.executionId ?? 'Unknown execution';
                    const isSelected = selected?.execution?.executionId === id;
                    return (
                      <tr class={isSelected ? 'selected-row' : ''} key={`${id}-${execution.revision}`}>
                        <td>
                          <span class="workflow-name">{execution.workflowId || 'Unnamed workflow'}</span>
                          <span class="run-id">{id}</span>
                        </td>
                        <td><StatusPill status={execution.status} /></td>
                        <td class="revision-cell">{execution.revision}</td>
                        <td class="row-action-cell">
                          <button
                            aria-label={`Open execution ${id}`}
                            class="icon-button"
                            type="button"
                            disabled={!execution.execution || busy}
                            onClick={() => selectExecution(execution)}
                          >
                            <span aria-hidden="true">↗</span>
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                  {executions.length === 0 && (
                    <tr><td class="empty-cell" colSpan={4}>No executions match this scope and filter.</td></tr>
                  )}
                </tbody>
              </table>
            </div>
            <div class="pagination-row">
              <button
                class="button button-quiet"
                type="button"
                disabled={busy || pageCursors.length < 2}
                onClick={previousPage}
              >
                Previous
              </button>
              <span>Page {pageCursors.length}</span>
              <button
                class="button button-quiet"
                type="button"
                disabled={busy || !nextCursor}
                onClick={nextPage}
              >
                Next page <span aria-hidden="true">→</span>
              </button>
            </div>
          </section>

          <section class="panel detail-panel" aria-labelledby="detail-heading">
            <div class="section-heading">
              <div>
                <p class="eyebrow">SCOPED DETAIL</p>
                <h3 id="detail-heading">{selected ? 'Execution detail' : 'Select an execution'}</h3>
              </div>
              {selected && <span class="revision-chip">rev {selected.revision}</span>}
            </div>

            {selected ? (
              <>
                <div class="detail-identity">
                  <p class="workflow-name">{selected.workflowId}</p>
                  <p class="run-id">{selected.execution?.executionId} · {selected.execution?.runId}</p>
                  <StatusPill status={selected.status} />
                </div>
                <dl class="metadata-grid">
                  <div><dt>Scope</dt><dd>{currentScope}</dd></div>
                  <div><dt>Workflow version</dt><dd>{selected.workflowVersion || '—'}</dd></div>
                  <div><dt>Observed revision</dt><dd>{selected.revision}</dd></div>
                  <div><dt>Authorization</dt><dd>Host authorized; principal not returned</dd></div>
                </dl>
                <section class="queue-status" aria-labelledby="queue-status-heading">
                  <h4 id="queue-status-heading">Queue status</h4>
                  {pendingStatus ? (
                    <dl class="metadata-grid">
                      <div><dt>Queue</dt><dd>{pendingStatus.queue || '—'}</dd></div>
                      <div><dt>Admission</dt><dd>{pendingStatus.admission || '—'}</dd></div>
                      <div><dt>Blocked reason</dt><dd>{pendingStatus.blockedReason || pendingStatus.gate?.reason || '—'}</dd></div>
                      <div><dt>Gate state</dt><dd>{pendingStatus.gate?.state || '—'}</dd></div>
                    </dl>
                  ) : (
                    <p class="empty-detail">Queue status is unavailable for this execution or scope.</p>
                  )}
                </section>

                <div class="control-box">
                  <div class="control-copy">
                    <p class="eyebrow">CONTROL</p>
                    <p>Each action uses the observed revision and a unique command ID.</p>
                  </div>
                  <div class="control-actions">
                    {selected.status === 'RUNNING' && (
                      <button class="button button-secondary" type="button" disabled={busy || selectedRevision === null} onClick={() => beginControl('pause')}>
                        Pause
                      </button>
                    )}
                    {selected.status === 'PAUSED' && (
                      <button class="button button-secondary" type="button" disabled={busy || selectedRevision === null} onClick={() => beginControl('resume')}>
                        Resume
                      </button>
                    )}
                    {selected.status === 'FAILED' && (
                      <>
                        <label class="field retry-node-field">
                          Retry from node
                          <input
                            value={retryNode}
                            onInput={(event) => setRetryNode(event.currentTarget.value)}
                          />
                        </label>
                        <button
                          class="button button-secondary"
                          type="button"
                          disabled={busy || selectedRevision === null || retryNode.trim().length === 0}
                          onClick={() => beginControl({ rerunFrom: { node: retryNode.trim() } })}
                        >
                          Retry execution
                        </button>
                      </>
                    )}
                    {!['SUCCEEDED', 'FAILED', 'TERMINATED', 'CANCELLED'].includes(selected.status) && (
                      <button class="button button-danger" type="button" disabled={busy || selectedRevision === null} onClick={() => beginControl('terminate')}>
                        Terminate
                      </button>
                    )}
                  </div>
                </div>

                {receipt && <ReceiptView receipt={receipt} scope={currentScope} />}
                {pendingReceipt && (
                  <div class="receipt-pending" role="status">
                    <p class="eyebrow">OUTCOME UNCERTAIN</p>
                    <p>Command <code>{pendingReceipt.commandId}</code> may have completed.</p>
                    <button class="button button-secondary" type="button" disabled={busy} onClick={checkReceipt}>
                      Query its receipt
                    </button>
                  </div>
                )}

                <div class="timeline-section">
                  <div class="section-heading compact-heading">
                    <div><p class="eyebrow">REDACTED EVENTS</p><h4>Timeline</h4></div>
                    <span class="count-badge">{timeline.length}</span>
                  </div>
                  {timeline.length ? (
                    <ol class="timeline-list">
                      {timeline.map((entry, index) => (
                        <li key={`${entry.sequence ?? index}-${entry.eventKind ?? ''}`}>
                          <span class="timeline-dot" aria-hidden="true" />
                          <div>
                            <p class="timeline-event">{entry.eventKind || entry.status || 'Event'}</p>
                            <p class="timeline-meta">
                              {entry.nodeId || 'Workflow'}
                              {entry.occurredAt ? ` · ${entry.occurredAt}` : ''}
                            </p>
                          </div>
                          <span class="timeline-sequence">{entry.sequence ?? '—'}</span>
                        </li>
                      ))}
                    </ol>
                  ) : (
                    <p class="empty-detail">No timeline events were returned.</p>
                  )}
                  {timelineNextToken && (
                    <div class="pagination-row">
                      <span>More events are available from the Host.</span>
                      <button class="button button-quiet" type="button" disabled={busy} onClick={nextTimelinePage}>
                        Next timeline page <span aria-hidden="true">→</span>
                      </button>
                    </div>
                  )}
                </div>
              </>
            ) : (
              <div class="empty-detail empty-selection">
                <span class="empty-icon" aria-hidden="true">⌕</span>
                <p>Choose a row to inspect its redacted detail and timeline.</p>
              </div>
            )}
          </section>
        </div>
      )}

      {session && !consoleInfo?.adminEnabled && (
        <aside class="availability-note" aria-label="Unavailable Host operations">
          <span class="availability-icon" aria-hidden="true">↗</span>
          <p>
            Worker and deployment views require a configured Host Admin endpoint and a separate
            Host admin bearer. Queue status is available inside each execution detail.
          </p>
        </aside>
      )}

      <footer class="page-footer">
        <span>Flektor Console · {import.meta.env.VITE_CONSOLE_VERSION ?? '1.0.0'}</span>
        <span>Host authorization and redaction remain authoritative.</span>
      </footer>

      <dialog
        aria-labelledby="confirm-title"
        class="confirm-dialog"
        ref={dialogRef}
        onCancel={(event) => {
          event.preventDefault();
          setConfirmAction(null);
        }}
        onClose={() => setConfirmAction(null)}
      >
        {confirmAction && (
          <div class="dialog-content">
            <h3 id="confirm-title">
              {confirmAction.kind === 'terminate'
                ? 'Terminate this execution?'
                : confirmAction.kind === 'build-state'
                  ? `Set build state to ${confirmAction.state}?`
                  : 'Change rollout policy?'}
            </h3>
            <p>The Host will authorize and apply this revision-guarded command. The console will not retry it automatically.</p>
            <dl class="dialog-scope">
              {confirmAction.kind === 'terminate' ? (
                <>
                  <div><dt>Scope</dt><dd>{currentScope}</dd></div>
                  <div><dt>Execution</dt><dd>{confirmAction.execution.execution?.executionId}</dd></div>
                  <div><dt>Expected revision</dt><dd>{confirmAction.execution.revision}</dd></div>
                </>
              ) : (
                <>
                  <div><dt>Scope</dt><dd>{session ? deploymentScopeLabel(session.productScope) : 'Host'}</dd></div>
                  <div><dt>Deployment build</dt><dd>{confirmAction.build.deployment} · {confirmAction.build.buildId}</dd></div>
                  <div><dt>Expected revision</dt><dd>{confirmAction.expectedRevision}</dd></div>
                  <div><dt>Command ID</dt><dd><code>{confirmAction.commandId}</code></dd></div>
                  {confirmAction.kind === 'rollout-policy' && <div><dt>Workflow</dt><dd>{confirmAction.workflowId}</dd></div>}
                </>
              )}
            </dl>
            <div class="dialog-actions">
              <button
                class="button button-quiet"
                ref={keepRunningRef}
                type="button"
                onClick={() => setConfirmAction(null)}
              >
                Cancel
              </button>
              <button
                class="button button-danger"
                type="button"
                disabled={busy}
                onClick={async () => {
                  const action = confirmAction;
                  setConfirmAction(null);
                  if (action.kind === 'terminate') {
                    await performControl(action.execution, 'terminate');
                  } else {
                    await performAdminMutation(action);
                  }
                }}
              >
                {confirmAction.kind === 'terminate'
                  ? 'Terminate execution'
                  : confirmAction.kind === 'build-state'
                    ? 'Confirm build state'
                    : 'Confirm rollout policy'}
              </button>
            </div>
          </div>
        )}
      </dialog>
    </main>
  );
}

function StatusPill({ status }: { status: string }) {
  const normalized = status.toLowerCase().replaceAll('_', ' ');
  return <span class={`status-pill status-${normalized.replaceAll(' ', '-')}`}>{normalized || 'unknown'}</span>;
}

function ReceiptView({ receipt, scope }: { receipt: CommandReceipt; scope: string }) {
  return (
    <section class="receipt-card" aria-labelledby="receipt-heading">
      <div class="receipt-title-row">
        <div><p class="eyebrow">CONTROL RECEIPT</p><h4 id="receipt-heading">Command recorded</h4></div>
        <span class="receipt-status">{receipt.status ?? 'Returned'}</span>
      </div>
      <dl class="metadata-grid receipt-metadata">
        <div><dt>Scope</dt><dd>{scope}</dd></div>
        <div><dt>Principal</dt><dd>{receipt.actor || 'Not returned by Host'}</dd></div>
        <div><dt>Command ID</dt><dd><code>{receipt.commandId ?? 'Unavailable'}</code></dd></div>
        <div><dt>Expected revision</dt><dd>{receipt.expectedRevision ?? receipt.observedRevision ?? 'Unavailable'}</dd></div>
        <div><dt>Applied revision</dt><dd>{receipt.appliedRevision ?? 'Unavailable'}</dd></div>
      </dl>
      {receipt.message && <p class="receipt-message">{receipt.message}</p>}
    </section>
  );
}

function ScheduleEvidenceView({
  evidence,
  scope,
}: {
  evidence: ScheduleActionEvidence;
  scope: string;
}) {
  const receipt = evidence.receipt;
  const occurrences = receipt && 'occurrences' in receipt ? receipt.occurrences : undefined;
  const writeReceipt = receipt && 'revision' in receipt ? receipt : undefined;
  const principal = receipt && 'principal' in receipt ? receipt.principal : undefined;
  return (
    <section class="receipt-card" aria-labelledby="schedule-evidence-heading">
      <div class="receipt-title-row">
        <div>
          <p class="eyebrow">SCHEDULE COMMAND</p>
          <h4 id="schedule-evidence-heading">
            {receipt ? 'Receipt returned' : 'Current state observed'}
          </h4>
        </div>
        <span class="receipt-status">{evidence.action}</span>
      </div>
      <dl class="metadata-grid receipt-metadata">
        <div><dt>Scope</dt><dd>{scope}</dd></div>
        <div><dt>Schedule</dt><dd><code>{evidence.scheduleId}</code></dd></div>
        <div>
          <dt>Command ID</dt>
          <dd><code>{(receipt && 'commandId' in receipt ? receipt.commandId : undefined) ?? evidence.commandId}</code></dd>
        </div>
        <div><dt>Principal</dt><dd>{principal || 'Not returned by Host'}</dd></div>
        <div><dt>Expected revision</dt><dd>{evidence.expectedRevision}</dd></div>
        <div><dt>Observed revision before command</dt><dd>{evidence.observedRevision}</dd></div>
        <div><dt>Receipt revision</dt><dd>{writeReceipt?.revision ?? 'Unavailable'}</dd></div>
        <div><dt>Current revision</dt><dd>{evidence.currentRevision ?? 'Unavailable'}</dd></div>
        {writeReceipt && <div><dt>Receipt status</dt><dd>{scheduleStatusLabel(writeReceipt.status ?? 'unknown')}</dd></div>}
        {receipt && <div><dt>Duplicate</dt><dd>{receipt.duplicate ? 'Yes' : 'No'}</dd></div>}
        {occurrences && <div><dt>Triggered occurrences</dt><dd>{occurrences.length}</dd></div>}
      </dl>
      {!receipt && (
        <p class="receipt-message">
          No command receipt was returned. The displayed revision is a current Host state read,
          not proof that this command was applied.
        </p>
      )}
      {occurrences?.map((occurrence, index) => (
        <p class="receipt-message" key={`${occurrence.occurrenceAt ?? index}-${index}`}>
          {occurrence.occurrenceAt || 'Occurrence'} · {occurrence.outcome ?? 'unknown'}
          {occurrence.execution?.executionId ? ` · ${occurrence.execution.executionId}` : ''}
        </p>
      ))}
    </section>
  );
}

function AdminReceiptView({ receipt, scope }: { receipt: AdminReceipt; scope: string }) {
  return (
    <section class="receipt-card" aria-labelledby="admin-receipt-heading">
      <div class="receipt-title-row">
        <h4 id="admin-receipt-heading">Deployment receipt</h4>
        <span class="receipt-status">{receipt.receipt?.state ?? 'Returned'}</span>
      </div>
      <dl class="metadata-grid receipt-metadata">
        <div><dt>Scope</dt><dd>{scope}</dd></div>
        <div><dt>Principal</dt><dd>{receipt.principal?.subject || 'Not returned by Host'} ({receipt.principal?.kind || 'unknown'})</dd></div>
        <div><dt>Command ID</dt><dd><code>{receipt.commandId ?? 'Unavailable'}</code></dd></div>
        <div><dt>Expected revision</dt><dd>{receipt.expectedRevision ?? 'Unavailable'}</dd></div>
        <div><dt>Applied revision</dt><dd>{receipt.receipt?.appliedRevision ?? 'Unavailable'}</dd></div>
        <div><dt>Durable</dt><dd>{receipt.receipt?.durable ? 'Yes' : 'No'}</dd></div>
      </dl>
    </section>
  );
}

function scheduleStatusLabel(status: string | number): string {
  if (typeof status === 'number') {
    return ({ 0: 'unspecified', 1: 'active', 2: 'paused', 3: 'deleted' } as Record<number, string>)[status]
      ?? 'unknown';
  }
  return status.replace(/^SCHEDULE_STATUS_/, '').replaceAll('_', ' ').toLowerCase();
}

function numericRevision(value: number | string | undefined): number | null {
  if (value === undefined) return null;
  const revision = Number(value);
  return Number.isSafeInteger(revision) && revision >= 0 ? revision : null;
}

function scopeLabel(scope: Scope): string {
  return `${scope.namespace} / ${scope.environment}`;
}

function deploymentScopeLabel(scope: Session['productScope']): string {
  return `${scope.organizationId} / ${scope.projectId} / ${scope.environment}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isUncertain(value: unknown): value is HostApiError {
  return value instanceof Error && 'uncertain' in value && value.uncertain === true;
}

function errorMessage(value: unknown): string {
  return value instanceof Error ? value.message : 'The Host request failed.';
}
