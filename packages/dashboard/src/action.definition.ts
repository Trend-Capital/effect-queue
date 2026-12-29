import { JobState } from '@trendcapital/effect-queue';
import { Schema } from 'effect';

const MAX_TEXT = 1_000;

const queue = Schema.String;
const id = Schema.String;
const lane = Schema.String;
const count = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const OwnLimits = {
  concurrency: Schema.NullOr(count),
  rate: Schema.NullOr(Schema.Struct({ max: count, durationMs: count })),
};
export type OwnLimits = Schema.Struct<typeof OwnLimits>['Type'];
const FinishedState = Schema.Literals([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]);
const CleanableState = Schema.Literals([
  JobState.COMPLETED,
  JobState.FAILED,
  JobState.CANCELLED,
  JobState.WAITING,
  JobState.DELAYED,
  JobState.WAITING_CHILDREN,
]);

/** What the fields of each action are, next to `action` and `queue`. */
const FIELDS = {
  pause: {},
  resume: {},
  /** `perLane` is what holds for each lane without limits of its own. Left out, it stays as it is. */
  'set-limits': { ...OwnLimits, perLane: Schema.optionalKey(Schema.Struct(OwnLimits)) },
  'pause-lane': { lane },
  'resume-lane': { lane },
  /** With null, the limits of all lanes hold for it again. */
  'set-lane-limits': { lane, limits: Schema.NullOr(Schema.Struct(OwnLimits)) },
  /** For how long the counts per minute are kept, or null to delete them and stop counting. */
  'keep-counts': { keepForMs: Schema.NullOr(count) },
  retry: { id },
  promote: { id },
  cancel: {
    id,
    reason: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(MAX_TEXT))),
    children: Schema.optionalKey(Schema.Boolean),
  },
  remove: { id, children: Schema.optionalKey(Schema.Boolean) },
  'change-priority': { id, priority: count },
  'change-delay': { id, delayMs: count },
  copy: { id },
  'retry-all': { state: FinishedState, limit: Schema.optionalKey(count) },
  'promote-all': {},
  clean: { state: CleanableState, olderThanMs: count, limit: Schema.optionalKey(count) },
  drain: { delayed: Schema.Boolean },
  'trigger-schedule': { id },
  'pause-schedule': { id },
  'resume-schedule': { id },
  'remove-schedule': { id },
} as const;

/** Everything that the dashboard can change, by the name that `authorize` permits it with. */
export type DashboardAction = keyof typeof FIELDS;

export const DASHBOARD_ACTIONS = Object.keys(FIELDS) as ReadonlyArray<DashboardAction>;

/** The body of `POST queue-api/action`. */
export type ActionRequest = {
  [Name in DashboardAction]: { readonly action: Name; readonly queue: string } & Schema.Struct<
    (typeof FIELDS)[Name]
  >['Type'];
}[DashboardAction];

export const ActionRequest = Schema.Union(
  DASHBOARD_ACTIONS.map((action) => Schema.Struct({ action: Schema.Literal(action), queue, ...FIELDS[action] })),
) as Schema.Constraint as Schema.Codec<ActionRequest>;
