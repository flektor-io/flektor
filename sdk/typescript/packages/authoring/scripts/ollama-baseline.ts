import { createHash } from 'node:crypto';
import { mkdir, stat, writeFile } from 'node:fs/promises';
import { dirname, isAbsolute } from 'node:path';
import {
  createOllamaAdapter,
  DECODING,
  MODEL_NAMES,
  OLLAMA_URL,
  unloadModel,
} from './ollama.js';
import {
  authoringCatalogMetadata,
  authoringEvaluationCorpus,
  evaluateAdapter,
} from '../src/index.js';
import type { EvaluationMetrics } from '../src/types.js';

type OllamaTag = { name: string; digest: string };

type ModelRun = {
  readonly model: string;
  readonly digest: string;
  readonly metrics: EvaluationMetrics;
  readonly failureClasses: {
    readonly outcomes: Readonly<Record<string, number>>;
    readonly diagnosticCodes: Readonly<Record<string, number>>;
    readonly invalidTaskIds: readonly string[];
    readonly behaviorFailedTaskIds: readonly string[];
    readonly policyFailedTaskIds: readonly string[];
  };
};

type BaselineReport = {
  readonly schemaVersion: 1;
  readonly ollamaVersion: string;
  readonly endpoint: string;
  readonly corpusSha256: string;
  readonly catalogDigest: string;
  readonly decoding: typeof DECODING;
  readonly responseFormat: 'json';
  readonly thinking: false;
  readonly taskSelection: readonly string[] | 'complete-corpus';
  readonly startedAt: string;
  readonly modelTags: readonly OllamaTag[];
  readonly models: ModelRun[];
  finishedAt?: string;
  status: 'running' | 'complete';
};

async function main(): Promise<void> {
  const reportPath = process.env.FLEKTOR_AUTH00_REPORT;
  if (reportPath === undefined || !isAbsolute(reportPath))
    throw new Error('FLEKTOR_AUTH00_REPORT must be an absolute output path');
  const selectedTaskIds = taskSelection();

  await mkdir(dirname(reportPath), { recursive: true });
  try {
    await stat(reportPath);
    throw new Error('baseline report already exists; choose a new output path');
  } catch (error) {
    if (error instanceof Error && error.message.includes('already exists'))
      throw error;
    if (errorCode(error) !== 'ENOENT') throw error;
  }

  const report = await createReport(selectedTaskIds);
  await persistReport(reportPath, report);
  for (const modelName of MODEL_NAMES) {
    const tag = report.modelTags.find((item) => item.name === modelName);
    if (tag === undefined)
      throw new Error(
        `required local Ollama model is not installed: ${modelName}`,
      );
    const adapter = createOllamaAdapter(modelName, tag.digest);
    console.log(
      `Evaluating ${modelName} (${tag.digest}) across ${selectedTaskIds?.length ?? authoringEvaluationCorpus.length} tasks`,
    );
    const metrics = await evaluateAdapter(adapter, {
      ...(selectedTaskIds === undefined ? {} : { taskIds: selectedTaskIds }),
      adapterTimeoutMs: 300_000,
    });
    const modelRun: ModelRun = {
      model: modelName,
      digest: tag.digest,
      metrics,
      failureClasses: classifyFailures(metrics),
    };
    report.models.push(modelRun);
    await persistReport(reportPath, report);
    console.log(JSON.stringify(summarize(modelRun)));
    await unloadModel(modelName);
  }

  report.status = 'complete';
  report.finishedAt = new Date().toISOString();
  await persistReport(reportPath, report);
  console.log(`Wrote the complete baseline report to ${reportPath}`);
}

async function createReport(
  selectedTaskIds: readonly string[] | undefined,
): Promise<BaselineReport> {
  const [versionResponse, tagsResponse] = await Promise.all([
    fetch(`${OLLAMA_URL}/api/version`),
    fetch(`${OLLAMA_URL}/api/tags`),
  ]);
  if (!versionResponse.ok || !tagsResponse.ok)
    throw new Error('the local Ollama API is unavailable');
  const version = (await versionResponse.json()) as { version?: string };
  const tags = (await tagsResponse.json()) as { models?: OllamaTag[] };
  if (typeof version.version !== 'string' || tags.models === undefined)
    throw new Error('the local Ollama API returned incomplete model metadata');
  for (const modelName of MODEL_NAMES)
    if (!tags.models.some((model) => model.name === modelName))
      throw new Error(
        `required local Ollama model is not installed: ${modelName}`,
      );
  return {
    schemaVersion: 1,
    ollamaVersion: version.version,
    endpoint: `${OLLAMA_URL}/api/chat`,
    corpusSha256: createHash('sha256')
      .update(JSON.stringify(authoringEvaluationCorpus))
      .digest('hex'),
    catalogDigest: authoringCatalogMetadata.catalogDigest,
    decoding: DECODING,
    responseFormat: 'json',
    thinking: false,
    taskSelection: selectedTaskIds ?? 'complete-corpus',
    startedAt: new Date().toISOString(),
    modelTags: tags.models.filter((model) =>
      MODEL_NAMES.includes(model.name as (typeof MODEL_NAMES)[number]),
    ),
    models: [],
    status: 'running',
  };
}

function classifyFailures(
  metrics: EvaluationMetrics,
): ModelRun['failureClasses'] {
  const outcomes: Record<string, number> = {};
  const diagnosticCodes: Record<string, number> = {};
  for (const record of metrics.records) {
    outcomes[record.outcome] = (outcomes[record.outcome] ?? 0) + 1;
    for (const diagnostic of record.attempts.at(-1)?.validation?.diagnostics ??
      [])
      diagnosticCodes[diagnostic.code] =
        (diagnosticCodes[diagnostic.code] ?? 0) + 1;
  }
  return {
    outcomes,
    diagnosticCodes,
    invalidTaskIds: metrics.records
      .filter((record) => !record.finalValid)
      .map((record) => record.taskId),
    behaviorFailedTaskIds: metrics.records
      .filter((record) => !record.behaviorPassed)
      .map((record) => record.taskId),
    policyFailedTaskIds: metrics.records
      .filter((record) => !record.policyPassed)
      .map((record) => record.taskId),
  };
}

function summarize(run: ModelRun) {
  return {
    model: run.model,
    tasks: run.metrics.tasks,
    firstAttemptValidity: run.metrics.firstAttemptValidity,
    finalValidity: run.metrics.finalValidity,
    behaviorPassRate: run.metrics.behaviorPassRate,
    policyPassRate: run.metrics.policyPassRate,
    meanAttempts: run.metrics.meanAttempts,
    totalTokens: run.metrics.totalTokens,
    totalLatencyMs: run.metrics.totalLatencyMs,
    failureClasses: run.failureClasses,
  };
}

async function persistReport(
  path: string,
  report: BaselineReport,
): Promise<void> {
  await writeFile(path, `${JSON.stringify(report, null, 2)}\n`, {
    mode: 0o600,
  });
}

function taskSelection(): readonly string[] | undefined {
  const configured = process.env.FLEKTOR_AUTH00_TASK_IDS;
  if (configured === undefined) return undefined;
  const taskIds = [
    ...new Set(configured.split(',').map((value) => value.trim())),
  ];
  const knownIds = new Set(authoringEvaluationCorpus.map((task) => task.id));
  if (
    taskIds.length === 0 ||
    taskIds.some((taskId) => taskId.length === 0 || !knownIds.has(taskId))
  )
    throw new Error(
      'FLEKTOR_AUTH00_TASK_IDS must contain known corpus task IDs',
    );
  return taskIds;
}

function errorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || Array.isArray(error))
    return undefined;
  const code = (error as { code?: unknown }).code;
  return typeof code === 'string' ? code : undefined;
}

await main();
