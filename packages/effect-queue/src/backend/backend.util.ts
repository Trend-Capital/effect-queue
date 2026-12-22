export function stalledReason(maxStalledCount: number): string {
  return `job stalled more than ${maxStalledCount} time(s)`;
}
