// Keep epoch-shaped deadlines while elapsed time follows a monotonic clock.
export function leaseNow(): number {
  return Math.floor(performance.timeOrigin + performance.now());
}
