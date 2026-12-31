import { AuthoringApiVersion, AuthoringDocument, AuthoringFragment, BuiltInFamily, CancelOn, CancelPrevious, CustomMetric, DocumentInclude, Edge, EdgeEndpoint, EdgeNodeRef, EdgeOutcome, FlektorError, FlektorErrorCategory, FlektorErrorCode, FlektorErrorOrigin, FlektorErrorScope, IncludeSection, InvocationTrigger, InvocationTriggerSource, MetricDimension, MetricsPolicy, NodeDispatch, NodeDocument, NodeMetricsPolicy, NodeTracePolicy, RetryPolicy$1 as RetryPolicy, TraceCaptureSelection, TraceValuePolicy, TriggerValueExpression, WorkflowMetadata, WorkflowTraceCapture, WorkflowTracePolicy } from "./index-<chunk>.js";
import { ApplicationExpressionFunction, ArchiveExecution, ArchiveExport, ArchiveHoldReceipt, ArchiveOperations, ArchivePage, ArchivePolicy, ArchivePolicySettings, ArchivePurgeBlocker, ArchivePurgeReceipt, ArchiveQuery, ArchivedExecutionInfo, ArchivedHistory, ArtifactManifest, ArtifactOperations, ArtifactOwner, ArtifactPart, ArtifactPartition, ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactWriteHandle, ArtifactWriteMetadata, AuthoringValidationOptions, CompactionSummary, Condition, Diagnostic, DiagnosticSource, ExecutionHandle, ExecutionResult, ExecutionStatus, ExecutionStatusSnapshot, Expression, ExpressionFunctionError, HostIsolation, LoadedWorkflowDefinition, NodeBuilder, PreflightReport, Report, ResourceLimits, SpanSpec, TraceSpec, ValidationLevel, ValueExpr, Workflow, WorkflowCallBinding, WorkflowCallOptions, WorkflowDefinition, WorkflowDefinitionLoadClassification, WorkflowDefinitionLoadError, WorkflowDefinitionLoader, WorkflowDocumentDefinition, WorkflowRegistration, condition } from "./runtime-<chunk>.js";
import { JsonArray, JsonObject, JsonPrimitive, JsonValue, cloneJson, isJsonObject, isJsonValue } from "./index-<chunk>.js";
import { WorkflowRef } from "./bridge-<chunk>.js";
import { Flektor, FlektorConnectOptions, FlektorCreateOptions, StartOptions, WorkflowCircuitBreakerMutation, WorkflowCircuitBreakerPrincipal, WorkflowCircuitBreakerSelector, WorkflowCircuitBreakerSnapshot, WorkflowCircuitBreakerState, WorkflowCircuitBreakers, WorkflowRegistrationBatchItem, WorkflowRegistrationBatchOptions, WorkflowTarget } from "./session-<chunk>.js";
import { DefinedHostOperator, HostOperatorContext, HostOperatorDefinition, HostOperatorDescriptor, HostOperatorEffect, HostOperatorError, HostOperatorErrorOptions, HostOperatorLogger, HostOperatorMetric, HostOperatorSecretResolver, defineHostOperator } from "./host-<chunk>.js";
type WeightedPickOptions = {
  value: ValueExpr;
  salt: ValueExpr;
  choices: ValueExpr;
};
type VarianceOptions = {
  from: ValueExpr;
};
type TruncateOptions = {
  value: ValueExpr;
  length: ValueExpr;
  suffix?: ValueExpr;
};
type UniqueByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};
type ToZoneOptions = {
  value: ValueExpr;
  zone: ValueExpr;
};
type TruncOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};
type TimeTruncateOptions = {
  value: ValueExpr;
  unit: ValueExpr;
  zone?: ValueExpr;
};
type TimeCompareOptions = {
  left: ValueExpr;
  right: ValueExpr;
};
type TimeDiffOptions = {
  from: ValueExpr;
  to: ValueExpr;
  unit?: ValueExpr;
};
type TimeFormatOptions = {
  value: ValueExpr;
  format: ValueExpr;
  zone?: ValueExpr;
};
type TimeParseOptions = {
  value: ValueExpr;
  format?: ValueExpr;
  zone?: ValueExpr;
};
type TimeToEpochOptions = {
  value: ValueExpr;
  unit?: ValueExpr;
};
type SwitchOptions = {
  value: ValueExpr;
  cases: ValueExpr;
  default?: ValueExpr;
};
type TakeOptions = {
  from: ValueExpr;
  count: ValueExpr;
};
type TemplateOptions = {
  template: ValueExpr;
  values: ValueExpr;
  escape?: ValueExpr;
  defaults?: ValueExpr;
};
type TimeAddOptions = {
  value: ValueExpr;
  duration: ValueExpr;
  zone?: ValueExpr;
};
type TimeBetweenOptions = {
  value: ValueExpr;
  start: ValueExpr;
  end: ValueExpr;
};
type SubstringOptions = {
  value: ValueExpr;
  start: ValueExpr;
  count?: ValueExpr;
};
type SubstringBytesOptions = {
  value: ValueExpr;
  start: ValueExpr;
  count?: ValueExpr;
};
type SumOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type SumByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};
type SplitOptions = {
  value: ValueExpr;
  separator: ValueExpr;
  limit?: ValueExpr;
};
type StartOfMonthOptions = {
  value: ValueExpr;
};
type StddevOptions = {
  from: ValueExpr;
};
type SliceOptions = {
  from: ValueExpr;
  start?: ValueExpr;
  offset?: ValueExpr;
  count?: ValueExpr;
};
type SomeOptions = {
  from: ValueExpr;
  where: ValueExpr;
};
type SortOptions = {
  from: ValueExpr;
  by?: ValueExpr;
  order?: ValueExpr;
};
type SortByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};
type RoundOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
  mode?: ValueExpr;
};
type SetOptions = {
  from: ValueExpr;
  path: ValueExpr;
  value: ValueExpr;
};
type RegexTestOptions = {
  pattern: ValueExpr;
  value: ValueExpr;
};
type RenameOptions = {
  from: ValueExpr;
  oldKey: ValueExpr;
  newKey: ValueExpr;
};
type RepeatOptions = {
  value: ValueExpr;
  count: ValueExpr;
};
type ReduceOptions = {
  from: ValueExpr;
  initial: ValueExpr;
  with: ValueExpr;
};
type RegexMatchOptions = {
  pattern: ValueExpr;
  value: ValueExpr;
};
type RegexMatchAllOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  flags?: ValueExpr;
};
type RegexReplaceOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  replacement: ValueExpr;
  flags?: ValueExpr;
};
type RegexSplitOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  flags?: ValueExpr;
  limit?: ValueExpr;
};
type RangeOptions = {
  start: ValueExpr;
  end: ValueExpr;
  step?: ValueExpr;
};
type RatioOptions = {
  value: ValueExpr;
  total: ValueExpr;
};
type ParseNumberOptions = {
  value: ValueExpr;
  decimalSeparator?: ValueExpr;
  groupSeparator?: ValueExpr;
};
type PartitionOptions = {
  from: ValueExpr;
  where: ValueExpr;
};
type PercentOptions = {
  value: ValueExpr;
  total: ValueExpr;
};
type PercentileOptions = {
  from: ValueExpr;
  percentile: ValueExpr;
  method?: ValueExpr;
};
type PickOptions = {
  from: ValueExpr;
  keys: ValueExpr;
};
type OmitOptions = {
  from: ValueExpr;
  keys: ValueExpr;
};
type PadEndOptions = {
  value: ValueExpr;
  length: ValueExpr;
  with?: ValueExpr;
};
type PadStartOptions = {
  value: ValueExpr;
  length: ValueExpr;
  with?: ValueExpr;
};
type NormalizeOptions = {
  value: ValueExpr;
  form?: ValueExpr;
};
type MinOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type MinByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};
type ModeOptions = {
  from: ValueExpr;
};
type MaxByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};
type MedianOptions = {
  from: ValueExpr;
};
type MapKeysOptions = {
  from: ValueExpr;
  to: ValueExpr;
};
type MapValuesOptions = {
  from: ValueExpr;
  to: ValueExpr;
};
type MaskOptions = {
  value: ValueExpr;
  visible: ValueExpr;
  character?: ValueExpr;
};
type MathOptions = {
  formula: string;
  vars?: ValueExpr;
};
type MaxOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type MapOptions = {
  from: ValueExpr;
  to: ValueExpr;
};
type LengthOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type KeyByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};
type IsoWeekOptions = {
  value: ValueExpr;
};
type JoinOptions = {
  items: ValueExpr;
  separator: ValueExpr;
  skipEmpty?: ValueExpr;
};
type IsLeapYearOptions = {
  value: ValueExpr;
};
type HasOptions = {
  from: ValueExpr;
  path: ValueExpr;
};
type HashBucketOptions = {
  value: ValueExpr;
  salt: ValueExpr;
  buckets: ValueExpr;
};
type HmacOptions = {
  algorithm: ValueExpr;
  key: ValueExpr;
  value: ValueExpr;
};
type GetOptions = {
  from: ValueExpr;
  path: ValueExpr;
  default?: ValueExpr;
};
type GroupByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};
type FlattenOptions = {
  from: ValueExpr;
  depth?: ValueExpr;
};
type FloorOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};
type FormatNumberOptions = {
  value: ValueExpr;
  decimals?: ValueExpr;
  decimalSeparator?: ValueExpr;
  groupSeparator?: ValueExpr;
  grouping?: ValueExpr;
  rounding?: ValueExpr;
};
type EveryOptions = {
  from: ValueExpr;
  where: ValueExpr;
};
type FilterOptions = {
  from: ValueExpr;
  where: ValueExpr;
};
type FindOptions = {
  from: ValueExpr;
  where: ValueExpr;
};
type FlatMapOptions = {
  from: ValueExpr;
  to: ValueExpr;
};
type EndOfMonthOptions = {
  value: ValueExpr;
};
type EpochToTimeOptions = {
  value: ValueExpr;
  unit?: ValueExpr;
};
type DistinctOptions = {
  from: ValueExpr;
};
type DivOptions = {
  left: ValueExpr;
  right: ValueExpr;
  precision?: ValueExpr;
  mode?: ValueExpr;
};
type DropOptions = {
  from: ValueExpr;
  count: ValueExpr;
};
type DateFormatOptions = {
  value: ValueExpr;
  format: ValueExpr;
};
type DateParseOptions = {
  value: ValueExpr;
  format: ValueExpr;
};
type DayOfWeekOptions = {
  value: ValueExpr;
};
type DaysInMonthOptions = {
  value: ValueExpr;
};
type DateAddDaysOptions = {
  value: ValueExpr;
  days: ValueExpr;
};
type DateAddMonthsOptions = {
  value: ValueExpr;
  months: ValueExpr;
};
type DateAddYearsOptions = {
  value: ValueExpr;
  years: ValueExpr;
};
type DateCompareOptions = {
  left: ValueExpr;
  right: ValueExpr;
};
type DateDiffOptions = {
  from: ValueExpr;
  to: ValueExpr;
  unit?: ValueExpr;
};
type CountOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type CountByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};
type CsvFormatOptions = {
  columns: ValueExpr;
  rows: ValueExpr;
};
type CallOptions = {
  fn: ValueExpr;
  args: ValueExpr;
};
type CeilOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};
type ChunkOptions = {
  from: ValueExpr;
  size: ValueExpr;
};
type AvgOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};
type AvgByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};
type Base64DecodeOptions = {
  value: ValueExpr;
  variant?: ValueExpr;
  padding?: ValueExpr;
};
type Base64EncodeOptions = {
  value: ValueExpr;
  variant?: ValueExpr;
  padding?: ValueExpr;
};
type AddBusinessDaysOptions = {
  value: ValueExpr;
  days: ValueExpr;
  holidays?: ValueExpr;
};
export declare const expr: {
  readonly weightedPick: (options: WeightedPickOptions) => Expression;
  readonly xmlParse: (value: ValueExpr) => Expression;
  readonly xor: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly xxhash: (value: ValueExpr) => Expression;
  readonly zip: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly urlEncodePath: (value: ValueExpr) => Expression;
  readonly uuid: () => Expression;
  readonly uuidV5: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly values: (value: ValueExpr) => Expression;
  readonly variance: (options: VarianceOptions) => Expression;
  readonly upper: (value: ValueExpr) => Expression;
  readonly uriParse: (value: ValueExpr) => Expression;
  readonly urlDecode: (value: ValueExpr) => Expression;
  readonly urlDecodePath: (value: ValueExpr) => Expression;
  readonly urlEncode: (value: ValueExpr) => Expression;
  readonly truncate: (options: TruncateOptions) => Expression;
  readonly typeOf: (value: ValueExpr) => Expression;
  readonly unflatten: (value: ValueExpr) => Expression;
  readonly union: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly uniqueBy: (options: UniqueByOptions) => Expression;
  readonly toZone: (options: ToZoneOptions) => Expression;
  readonly trim: (value: ValueExpr) => Expression;
  readonly trimEnd: (value: ValueExpr) => Expression;
  readonly trimStart: (value: ValueExpr) => Expression;
  readonly trunc: (options: TruncOptions) => Expression;
  readonly timeTruncate: (options: TimeTruncateOptions) => Expression;
  readonly toDecimal: (value: ValueExpr) => Expression;
  readonly toInt: (value: ValueExpr) => Expression;
  readonly toNumber: (value: ValueExpr) => Expression;
  readonly toString: (value: ValueExpr) => Expression;
  readonly timeCompare: (options: TimeCompareOptions) => Expression;
  readonly timeDiff: (options: TimeDiffOptions) => Expression;
  readonly timeFormat: (options: TimeFormatOptions) => Expression;
  readonly timeParse: (options: TimeParseOptions) => Expression;
  readonly timeToEpoch: (options: TimeToEpochOptions) => Expression;
  readonly switch: (options: SwitchOptions) => Expression;
  readonly take: (options: TakeOptions) => Expression;
  readonly template: (options: TemplateOptions) => Expression;
  readonly timeAdd: (options: TimeAddOptions) => Expression;
  readonly timeBetween: (options: TimeBetweenOptions) => Expression;
  readonly sub: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly substring: (options: SubstringOptions) => Expression;
  readonly substringBytes: (options: SubstringBytesOptions) => Expression;
  readonly sum: (options: SumOptions) => Expression;
  readonly sumBy: (options: SumByOptions) => Expression;
  readonly split: (options: SplitOptions) => Expression;
  readonly sqrt: (value: ValueExpr) => Expression;
  readonly startOfMonth: (options: StartOfMonthOptions) => Expression;
  readonly startsWith: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly stddev: (options: StddevOptions) => Expression;
  readonly slice: (options: SliceOptions) => Expression;
  readonly slugify: (value: ValueExpr) => Expression;
  readonly some: (options: SomeOptions) => Expression;
  readonly sort: (options: SortOptions) => Expression;
  readonly sortBy: (options: SortByOptions) => Expression;
  readonly sha3_256: (value: ValueExpr) => Expression;
  readonly sha512: (value: ValueExpr) => Expression;
  readonly shiftLeft: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly shiftRight: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly sign: (value: ValueExpr) => Expression;
  readonly right: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly rightBytes: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly round: (options: RoundOptions) => Expression;
  readonly set: (options: SetOptions) => Expression;
  readonly sha256: (value: ValueExpr) => Expression;
  readonly regexTest: (options: RegexTestOptions) => Expression;
  readonly rename: (options: RenameOptions) => Expression;
  readonly repeat: (options: RepeatOptions) => Expression;
  readonly replace: (source: ValueExpr, search: ValueExpr, replacement: ValueExpr) => Expression;
  readonly reverse: (value: ValueExpr) => Expression;
  readonly reduce: (options: ReduceOptions) => Expression;
  readonly regexMatch: (options: RegexMatchOptions) => Expression;
  readonly regexMatchAll: (options: RegexMatchAllOptions) => Expression;
  readonly regexReplace: (options: RegexReplaceOptions) => Expression;
  readonly regexSplit: (options: RegexSplitOptions) => Expression;
  readonly pow: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly queryBuild: (value: ValueExpr) => Expression;
  readonly queryParse: (value: ValueExpr) => Expression;
  readonly range: (options: RangeOptions) => Expression;
  readonly ratio: (options: RatioOptions) => Expression;
  readonly parseNumber: (options: ParseNumberOptions) => Expression;
  readonly partition: (options: PartitionOptions) => Expression;
  readonly percent: (options: PercentOptions) => Expression;
  readonly percentile: (options: PercentileOptions) => Expression;
  readonly pick: (options: PickOptions) => Expression;
  readonly now: () => Expression;
  readonly nth: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly omit: (options: OmitOptions) => Expression;
  readonly padEnd: (options: PadEndOptions) => Expression;
  readonly padStart: (options: PadStartOptions) => Expression;
  readonly mul: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly neg: (value: ValueExpr) => Expression;
  readonly neq: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly normalize: (options: NormalizeOptions) => Expression;
  readonly not: (value: ValueExpr) => Expression;
  readonly min: (options: MinOptions) => Expression;
  readonly min2: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly minBy: (options: MinByOptions) => Expression;
  readonly mod: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly mode: (options: ModeOptions) => Expression;
  readonly max2: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly maxBy: (options: MaxByOptions) => Expression;
  readonly median: (options: MedianOptions) => Expression;
  readonly merge: (...values: ValueExpr[]) => Expression;
  readonly mergeDeep: (...values: ValueExpr[]) => Expression;
  readonly mapKeys: (options: MapKeysOptions) => Expression;
  readonly mapValues: (options: MapValuesOptions) => Expression;
  readonly mask: (options: MaskOptions) => Expression;
  readonly math: (options: MathOptions) => Expression;
  readonly max: (options: MaxOptions) => Expression;
  readonly lengthGraphemes: (value: ValueExpr) => Expression;
  readonly lower: (value: ValueExpr) => Expression;
  readonly lt: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly lte: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly map: (options: MapOptions) => Expression;
  readonly lcm: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly left: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly leftBytes: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly length: (options: LengthOptions) => Expression;
  readonly lengthBytes: (value: ValueExpr) => Expression;
  readonly jsonParse: (value: ValueExpr) => Expression;
  readonly jsonStringify: (value: ValueExpr) => Expression;
  readonly keyBy: (options: KeyByOptions) => Expression;
  readonly keys: (value: ValueExpr) => Expression;
  readonly last: (value: ValueExpr) => Expression;
  readonly isNumber: (value: ValueExpr) => Expression;
  readonly isObject: (value: ValueExpr) => Expression;
  readonly isoWeek: (options: IsoWeekOptions) => Expression;
  readonly isString: (value: ValueExpr) => Expression;
  readonly join: (options: JoinOptions) => Expression;
  readonly isArray: (value: ValueExpr) => Expression;
  readonly isBool: (value: ValueExpr) => Expression;
  readonly isEmpty: (value: ValueExpr) => Expression;
  readonly isLeapYear: (options: IsLeapYearOptions) => Expression;
  readonly isNull: (value: ValueExpr) => Expression;
  readonly if: (condition: ValueExpr, whenTrue: ValueExpr, whenFalse: ValueExpr) => Expression;
  readonly in: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly includes: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly indexOf: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly intersect: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly has: (options: HasOptions) => Expression;
  readonly hashBucket: (options: HashBucketOptions) => Expression;
  readonly hexDecode: (value: ValueExpr) => Expression;
  readonly hexEncode: (value: ValueExpr) => Expression;
  readonly hmac: (options: HmacOptions) => Expression;
  readonly gcd: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly get: (options: GetOptions) => Expression;
  readonly groupBy: (options: GroupByOptions) => Expression;
  readonly gt: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly gte: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly flatten: (options: FlattenOptions) => Expression;
  readonly flattenObject: (value: ValueExpr) => Expression;
  readonly floor: (options: FloorOptions) => Expression;
  readonly formatNumber: (options: FormatNumberOptions) => Expression;
  readonly fromEntries: (value: ValueExpr) => Expression;
  readonly every: (options: EveryOptions) => Expression;
  readonly filter: (options: FilterOptions) => Expression;
  readonly find: (options: FindOptions) => Expression;
  readonly first: (value: ValueExpr) => Expression;
  readonly flatMap: (options: FlatMapOptions) => Expression;
  readonly endOfMonth: (options: EndOfMonthOptions) => Expression;
  readonly endsWith: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly entries: (value: ValueExpr) => Expression;
  readonly epochToTime: (options: EpochToTimeOptions) => Expression;
  readonly eq: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly diff: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly difference: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly distinct: (options: DistinctOptions) => Expression;
  readonly div: (options: DivOptions) => Expression;
  readonly drop: (options: DropOptions) => Expression;
  readonly dateFormat: (options: DateFormatOptions) => Expression;
  readonly dateParse: (options: DateParseOptions) => Expression;
  readonly dayOfWeek: (options: DayOfWeekOptions) => Expression;
  readonly daysInMonth: (options: DaysInMonthOptions) => Expression;
  readonly default: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly dateAddDays: (options: DateAddDaysOptions) => Expression;
  readonly dateAddMonths: (options: DateAddMonthsOptions) => Expression;
  readonly dateAddYears: (options: DateAddYearsOptions) => Expression;
  readonly dateCompare: (options: DateCompareOptions) => Expression;
  readonly dateDiff: (options: DateDiffOptions) => Expression;
  readonly count: (options: CountOptions) => Expression;
  readonly countBy: (options: CountByOptions) => Expression;
  readonly crc32: (value: ValueExpr) => Expression;
  readonly csvFormat: (options: CsvFormatOptions) => Expression;
  readonly csvParse: (value: ValueExpr) => Expression;
  readonly coalesce: (...values: ValueExpr[]) => Expression;
  readonly concat: (...values: ValueExpr[]) => Expression;
  readonly concatArrays: (...values: ValueExpr[]) => Expression;
  readonly constantTimeEq: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly contains: (value: ValueExpr, search: ValueExpr) => Expression;
  readonly call: (options: CallOptions) => Expression;
  readonly capitalize: (value: ValueExpr) => Expression;
  readonly ceil: (options: CeilOptions) => Expression;
  readonly chunk: (options: ChunkOptions) => Expression;
  readonly clamp: (left: ValueExpr, right: ValueExpr, third: ValueExpr) => Expression;
  readonly bitAnd: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly bitNot: (value: ValueExpr) => Expression;
  readonly bitOr: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly bitXor: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly blake3: (value: ValueExpr) => Expression;
  readonly avg: (options: AvgOptions) => Expression;
  readonly avgBy: (options: AvgByOptions) => Expression;
  readonly base64Decode: (options: Base64DecodeOptions) => Expression;
  readonly base64Encode: (options: Base64EncodeOptions) => Expression;
  readonly between: (left: ValueExpr, right: ValueExpr, third: ValueExpr) => Expression;
  readonly abs: (value: ValueExpr) => Expression;
  readonly add: (left: ValueExpr, right: ValueExpr) => Expression;
  readonly addBusinessDays: (options: AddBusinessDaysOptions) => Expression;
  readonly all: (...values: ValueExpr[]) => Expression;
  readonly any: (...values: ValueExpr[]) => Expression;
};
export declare function preflight(input: unknown): PreflightReport<AuthoringDocument>;
export { type ApplicationExpressionFunction, type ArchiveExecution, type ArchiveExport, type ArchiveHoldReceipt, type ArchiveOperations, type ArchivePage, type ArchivePolicy, type ArchivePolicySettings, type ArchivePurgeBlocker, type ArchivePurgeReceipt, type ArchiveQuery, type ArchivedExecutionInfo, type ArchivedHistory, type ArtifactManifest, type ArtifactOperations, type ArtifactOwner, type ArtifactPart, type ArtifactPartition, type ArtifactProducer, type ArtifactRef, type ArtifactRetention, type ArtifactScope, type ArtifactWriteHandle, type ArtifactWriteMetadata, type AuthoringApiVersion, type AuthoringDocument, type AuthoringFragment, type AuthoringValidationOptions, type BuiltInFamily, type CancelOn, type CancelPrevious, type CompactionSummary, type Condition, type CustomMetric, type DefinedHostOperator, type Diagnostic, type DiagnosticSource, type DocumentInclude, type Edge, type EdgeEndpoint, type EdgeNodeRef, type EdgeOutcome, type ExecutionHandle, type ExecutionResult, type ExecutionStatus, type ExecutionStatusSnapshot, type Expression, ExpressionFunctionError, Flektor, type FlektorConnectOptions, type FlektorCreateOptions, FlektorError, type FlektorErrorCategory, type FlektorErrorCode, type FlektorErrorOrigin, type FlektorErrorScope, type HostIsolation, type HostOperatorContext, type HostOperatorDefinition, type HostOperatorDescriptor, type HostOperatorEffect, HostOperatorError, type HostOperatorErrorOptions, type HostOperatorLogger, type HostOperatorMetric, type HostOperatorSecretResolver, type IncludeSection, type InvocationTrigger, type InvocationTriggerSource, type JsonArray, type JsonObject, type JsonPrimitive, type JsonValue, type LoadedWorkflowDefinition, type MetricDimension, type MetricsPolicy, NodeBuilder, type NodeDispatch, type NodeDocument, type NodeMetricsPolicy, type NodeTracePolicy, type PreflightReport, type Report, type ResourceLimits, type RetryPolicy, type SpanSpec, type StartOptions, type TraceCaptureSelection, type TraceSpec, type TraceValuePolicy, type TriggerValueExpression, type ValidationLevel, type ValueExpr, Workflow, type WorkflowCallBinding, type WorkflowCallOptions, type WorkflowCircuitBreakerMutation, type WorkflowCircuitBreakerPrincipal, type WorkflowCircuitBreakerSelector, type WorkflowCircuitBreakerSnapshot, type WorkflowCircuitBreakerState, WorkflowCircuitBreakers, type WorkflowDefinition, type WorkflowDefinitionLoadClassification, WorkflowDefinitionLoadError, type WorkflowDefinitionLoader, type WorkflowDocumentDefinition, type WorkflowMetadata, WorkflowRef, type WorkflowRegistration, type WorkflowRegistrationBatchItem, type WorkflowRegistrationBatchOptions, type WorkflowTarget, type WorkflowTraceCapture, type WorkflowTracePolicy, cloneJson, condition, defineHostOperator, isJsonObject, isJsonValue };