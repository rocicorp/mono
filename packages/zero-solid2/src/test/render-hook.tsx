import {render} from '@solidjs/web';
import {getOwner, type Element, type Owner} from 'solid-js';

/**
 * Runs `hook` in a rendered component, optionally inside `wrapper`, the way
 * `renderHook` of `@solidjs/testing-library` does for Solid 1.
 */
export function renderHook<A extends unknown[], R>(
  hook: (...args: A) => R,
  options: {
    initialProps?: A | undefined;
    wrapper?: ((props: {children: Element}) => Element) | undefined;
  } = {},
): {result: R; owner: Owner; cleanup: () => void} {
  let result: {value: R} | undefined;
  let owner: Owner | null = null;
  const Hook = () => {
    owner = getOwner();
    result = {value: hook(...((options.initialProps ?? []) as A))};
    return null;
  };
  const Wrapper = options.wrapper;
  const cleanup = render(
    () =>
      Wrapper ? (
        <Wrapper>
          <Hook />
        </Wrapper>
      ) : (
        <Hook />
      ),
    document.createElement('div'),
  );
  if (!result || !owner) {
    throw new Error('The hook did not run');
  }
  return {result: result.value, owner, cleanup};
}
