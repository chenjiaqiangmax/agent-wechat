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

/**
 * 候选群列表：去掉已退出的群。
 *
 * `isInGroup === false` 是服务端从 profile 的 `is_in_chat_room=2` 读出来的「已退群/被移出」。
 * `true` 与 `null`（那一行读不出状态）都保留：把「不知道」当成「已退」会让一个读不出资料的
 * 账号把整张名单清空，也和服务端「只有明确读作已退才拒发」的判据对齐。
 */
export function selectableGroups<T extends { id: string; isInGroup?: boolean | null }>(
  groups: readonly T[],
): T[] {
  return groups.filter((group) => group.isInGroup !== false);
}

