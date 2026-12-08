// 定时群发「选群」区的纯逻辑：全选/取消全选只作用于当前可见的群。
// 独立成 .ts（不含 JSX）是为了 node:test 能直接 import，不依赖 React。
/** 可见列表是否已全部在 targets 里；列表为空视为「未全选」。 */
export function allVisibleSelected(visible: { id: string }[], targets: string[]): boolean {
  return visible.length > 0 && visible.every((group) => targets.includes(group.id));
}

/**
 * 全选/取消全选当前可见的群。已全选 → 从 targets 里剔除可见项；否则 → 并入可见项。
 * 看不见的群（被搜索过滤掉的）原样保留，不会被误清。
 */
export function toggleVisibleTargets(
  visible: { id: string }[],
  targets: string[],
  allOn: boolean,
): string[] {
  const visibleIds = new Set(visible.map((group) => group.id));
  return allOn
    ? targets.filter((id) => !visibleIds.has(id))
    : [...new Set([...targets, ...visibleIds])];
}

