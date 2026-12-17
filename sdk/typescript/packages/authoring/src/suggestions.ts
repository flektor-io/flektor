export function nearestNames(
  value: string,
  candidates: readonly string[],
  maximum = 3,
): string[] {
  const bounded = value.slice(0, 128).toLowerCase();
  const ranked = candidates.map((candidate) => ({
    candidate,
    distance: editDistance(bounded, candidate.toLowerCase()),
  }));
  ranked.sort((left, right) =>
    left.distance === right.distance
      ? left.candidate < right.candidate
        ? -1
        : left.candidate > right.candidate
          ? 1
          : 0
      : left.distance - right.distance,
  );
  const threshold = Math.max(2, Math.floor(bounded.length / 3));
  return ranked
    .filter((item) => item.distance <= threshold)
    .slice(0, maximum)
    .map((item) => item.candidate);
}

function editDistance(left: string, right: string): number {
  if (left.length > 128 || right.length > 128) return 129;
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let row = 1; row <= left.length; row++) {
    const current = [row];
    for (let column = 1; column <= right.length; column++) {
      current[column] = Math.min(
        (current[column - 1] ?? 129) + 1,
        (previous[column] ?? 129) + 1,
        (previous[column - 1] ?? 129) +
          (left[row - 1] === right[column - 1] ? 0 : 1),
      );
    }
    previous = current;
  }
  return previous[right.length] ?? 129;
}
