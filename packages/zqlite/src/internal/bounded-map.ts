import {getOrInsertComputed} from '../../../shared/src/map.ts';

/**
 * Like {@link getOrInsertComputed}, for a cache whose keys are expected to
 * repeat: it is cleared once it has `maxSize` entries, in case they never do.
 */
export function getOrInsertBounded<K, V extends {} | null>(
  map: Map<K, V>,
  key: K,
  maxSize: number,
  compute: () => NoInfer<V>,
): V {
  if (map.size >= maxSize && !map.has(key)) {
    map.clear();
  }
  return getOrInsertComputed(map, key, compute);
}
