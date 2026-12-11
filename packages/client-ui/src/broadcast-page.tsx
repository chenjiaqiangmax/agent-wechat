/**
 * Scheduled group messages: one page, one row per task.
 *
 * A task owns its schedule, its text and its groups, so two tasks never share a
 * setting. Attachments are uploaded while the task is edited; the stored upload
 * id is reused on every run instead of staging the file again per group.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { NativeWeChatClient } from "@agent-wechat/shared";
import { isNativeTombstone } from "@agent-wechat/shared";
import {
  accountAttachmentLimits,
  reviewAttachments,
  type AttachmentLimits,
} from "./composer-attachments.ts";
import type {
  NativeBroadcastTask,
  NativeBroadcastTaskInput,
  NativeBroadcastTargetResult,
  NativeGroup,
} from "@agent-wechat/shared";
import { t } from "./i18n.ts";
import {
  allVisibleSelected,
  selectableGroups,
  toggleVisibleTargets,
} from "./broadcast-targets.ts";

const WEEKDAY_LABELS: { value: string; label: string }[] = [
  { value: "1", label: "一" },
  { value: "2", label: "二" },
  { value: "3", label: "三" },
  { value: "4", label: "四" },
  { value: "5", label: "五" },
  { value: "6", label: "六" },
  { value: "7", label: "日" },
];

type Draft = {
  id?: string;
  enabled: boolean;
  scheduleKind: "daily" | "weekly";
  timeOfDay: string;
  weekdays: string[];
  text: string;
  attachment: { kind: string; sourceId: string; name: string; size: number } | null;
  targets: string[];
};

function emptyDraft(): Draft {
  return {
    enabled: true,
    scheduleKind: "daily",
    timeOfDay: "09:00",
    weekdays: ["1", "2", "3", "4", "5"],
    text: "",
    attachment: null,
    targets: [],
  };
}

function draftOf(task: NativeBroadcastTask): Draft {
  return {
    id: task.id,
    enabled: task.enabled,
    scheduleKind: task.scheduleKind,
    timeOfDay: task.timeOfDay,
    weekdays: task.weekdays ? task.weekdays.split(",").filter(Boolean) : [],
    text: task.text,
    attachment: task.attachment,
    targets: [...task.targets],
  };
}

function inputOf(draft: Draft): NativeBroadcastTaskInput {
  return {
    enabled: draft.enabled,
    scheduleKind: draft.scheduleKind,
    timeOfDay: draft.timeOfDay,
    weekdays: draft.scheduleKind === "weekly" ? draft.weekdays.join(",") : "",
    text: draft.text,
    attachment: draft.attachment,
    targets: draft.targets,
  };
}

/** `HH:MM` from unix seconds, in the browser's own time zone. */
function clockText(seconds: number | null): string {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  return `${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
}

function dayText(seconds: number | null): string {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  return `${date.getMonth() + 1}-${String(date.getDate()).padStart(2, "0")} ${clockText(seconds)}`;
}

/** The per-kind upload ceiling the hub advertises, for the dialog's hint. */
function formatLimits(limits: AttachmentLimits): string {
  const mib = (bytes: number) => `${Math.floor(bytes / 1024 / 1024)} MiB`;
  return `图片 ${mib(limits.image)}、视频 ${mib(limits.video)}、文件 ${mib(limits.file)}`;
}

/** The label the composer uses for a staged attachment kind. */
function kindText(kind: string): string {
  if (kind === "image") return "图片";
  if (kind === "video") return "视频";
  return "文件";
}

function scheduleText(task: NativeBroadcastTask): string {
  if (task.scheduleKind === "daily") return `每天 ${task.timeOfDay}`;
  const days = task.weekdays
    .split(",")
    .filter(Boolean)
    .map((day) => WEEKDAY_LABELS.find((item) => item.value === day)?.label ?? day)
    .join("、");
  return `每周${days} ${task.timeOfDay}`;
}

export function BroadcastPage({
  client,
  account,
}: {
  client: NativeWeChatClient;
  account: string;
}) {
  const [tasks, setTasks] = useState<NativeBroadcastTask[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [running, setRunning] = useState<string | null>(null);
  const abort = useRef<AbortController | null>(null);

  const load = useCallback(async () => {
    abort.current?.abort();
    const controller = new AbortController();
    abort.current = controller;
    try {
      const page = await client.broadcastTasks(account, controller.signal);
      setTasks(page.items);
      setError(null);
    } catch (cause) {
      if (!controller.signal.aborted) setError(String(cause));
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }, [client, account]);

  useEffect(() => {
    void load();
    return () => abort.current?.abort();
  }, [load]);

  const toggle = async (task: NativeBroadcastTask) => {
    try {
      await client.updateBroadcastTask(account, task.id, {
        ...inputOf(draftOf(task)),
        enabled: !task.enabled,
      });
      await load();
    } catch (cause) {
      setError(String(cause));
    }
  };

  const remove = async (task: NativeBroadcastTask) => {
    try {
      await client.removeBroadcastTask(account, task.id);
      await load();
    } catch (cause) {
      setError(String(cause));
    }
  };

  const runNow = async (task: NativeBroadcastTask) => {
    setRunning(task.id);
    try {
      const outcome = await client.runBroadcastTask(account, task.id);
      const failed = outcome.results.filter((item) => !item.ok);
      setError(
        failed.length === 0
          ? null
          : `立即发送：${outcome.results.length - failed.length} 成功，${failed.length} 失败`,
      );
      await load();
    } catch (cause) {
      setError(String(cause));
    } finally {
      setRunning(null);
    }
  };

  return (
    <section className="broadcast-page">
      <header className="broadcast-head">
        <div>
          <h2>定时群发</h2>
          <p className="broadcast-sub">
            任务只在微信客户端开着、hub 正在运行时触发；错过的时间点不补发。
          </p>
        </div>
        <button className="primary" onClick={() => setDraft(emptyDraft())}>
          新建任务
        </button>
      </header>

      {error && <div className="broadcast-error">{error}</div>}
      {loading && <p className="broadcast-empty">正在读取任务…</p>}
      {!loading && tasks.length === 0 && (
        <p className="broadcast-empty">还没有定时任务。点「新建任务」开始。</p>
      )}

      {tasks.length > 0 && (
        <table className="broadcast-table">
          <thead>
            <tr>
              <th>状态</th>
              <th>周期</th>
              <th>内容</th>
              <th>群</th>
              <th>下次</th>
              <th>上次结果</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {tasks.map((task) => (
              <tr key={task.id} className={task.enabled ? "" : "disabled"}>
                <td>
                  <button
                    className={task.enabled ? "chip on" : "chip"}
                    onClick={() => void toggle(task)}
                    title={task.enabled ? "点击停用" : "点击启用"}
                  >
                    {task.enabled ? "启用" : "停用"}
                  </button>
                </td>
                <td>{scheduleText(task)}</td>
                <td className="broadcast-content">
                  {task.attachment && (
                    <span className="broadcast-attach">
                      {kindText(task.attachment.kind)}：
                      {task.attachment.name || "未命名"}
                    </span>
                  )}
                  {task.text && <span>{task.text.slice(0, 40)}</span>}
                </td>
                <td>{task.targets.length} 个</td>
                <td>{dayText(task.nextRunAt)}</td>
                <td>
                  <ResultCell result={task.lastResult?.results ?? null} />
                </td>
                <td className="broadcast-actions">
                  <button
                    onClick={() => void runNow(task)}
                    disabled={running === task.id}
                  >
                    {running === task.id ? "发送中…" : "立即发送"}
                  </button>
                  <button onClick={() => setDraft(draftOf(task))}>编辑</button>
                  <button className="danger" onClick={() => void remove(task)}>
                    删除
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {draft && (
        <TaskDialog
          client={client}
          account={account}
          draft={draft}
          onChange={setDraft}
          onClose={() => setDraft(null)}
          onSaved={async () => {
            setDraft(null);
            await load();
          }}
        />
      )}
    </section>
  );
}

function ResultCell({ result }: { result: NativeBroadcastTargetResult[] | null }) {
  if (!result || result.length === 0) return <span className="muted">—</span>;
  const failed = result.filter((item) => !item.ok);
  if (failed.length === 0) {
    return <span className="ok">{result.length} 个群全部成功</span>;
  }
  const reason = failed[0].reason ?? "unknown";
  return (
    <span className="bad" title={failed.map((item) => `${item.threadId}: ${item.reason}`).join("\n")}>
      {result.length - failed.length}/{result.length} 成功
      <small>{reason}</small>
    </span>
  );
}

function TaskDialog({
  client,
  account,
  draft,
  onChange,
  onClose,
  onSaved,
}: {
  client: NativeWeChatClient;
  account: string;
  draft: Draft;
  onChange: (draft: Draft) => void;
  onClose: () => void;
  onSaved: () => Promise<void>;
}) {
  const [groups, setGroups] = useState<NativeGroup[]>([]);
  const [query, setQuery] = useState("");
  const [saving, setSaving] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [limits, setLimits] = useState<AttachmentLimits | undefined>(undefined);
  const [kinds, setKinds] = useState<readonly string[]>([]);
  const fileInput = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();
    void (async () => {
      try {
        // Both come from the same account: the groups to pick, and the limits
        // the hub enforces on what may be uploaded.
        // The capabilities decide what may be attached, so they are fetched on
        // their own: a group-list failure must not leave the picker unusable.
        const capabilities = await client
          .capabilities(account)
          .catch((): Record<string, unknown> => ({}));
        if (!cancelled) {
          setLimits(accountAttachmentLimits(capabilities));
          setKinds(Array.isArray(capabilities.mediaKinds) ? capabilities.mediaKinds : []);
        }
        const page = await client.groups(account, { limit: 200 }, controller.signal);
        if (!cancelled) {
          // A tombstone marks a group the account can no longer address, and a
          // group whose profile row says the account left is not a candidate at
          // all: offering it would only queue a send that must be refused.
          setGroups(
            selectableGroups(
              page.items.filter((item): item is NativeGroup => !isNativeTombstone(item)),
            ),
          );
        }
      } catch (cause) {
        if (!cancelled) setError(`读取群列表失败：${String(cause)}`);
      }
    })();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [client, account]);

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return groups;
    return groups.filter((group) =>
      (group.displayName ?? group.id).toLowerCase().includes(needle),
    );
  }, [groups, query]);

  const toggleTarget = (id: string) => {
    const has = draft.targets.includes(id);
    onChange({
      ...draft,
      targets: has
        ? draft.targets.filter((item) => item !== id)
        : [...draft.targets, id],
    });
  };

  // 全选/取消都只作用于当前可见的群：搜索后再全选，只勾匹配项，不会把看不见的群一起带上
  const visibleAllOn = allVisibleSelected(visible, draft.targets);
  const toggleVisible = () =>
    onChange({ ...draft, targets: toggleVisibleTargets(visible, draft.targets, visibleAllOn) });

  const upload = async (file: File) => {
    setUploading(true);
    setError(null);
    try {
      // Same review the composer uses: the kind comes from the file, and an
      // empty or oversized file is refused here instead of by the hub.
      const [reviewed] = reviewAttachments([file], kinds, limits);
      const source = await client.upload(
        account,
        reviewed.file,
        reviewed.file.name,
        reviewed.file.type || "application/octet-stream",
      );
      onChange({
        ...draft,
        attachment: {
          kind: reviewed.kind,
          sourceId: source.id,
          name: reviewed.file.name,
          size: reviewed.file.size,
        },
      });
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : `上传失败：${String(cause)}`);
    } finally {
      setUploading(false);
      if (fileInput.current) fileInput.current.value = "";
    }
  };

  const save = async () => {
    setSaving(true);
    setError(null);
    try {
      const body = inputOf(draft);
      if (draft.id) {
        await client.updateBroadcastTask(account, draft.id, body);
      } else {
        await client.createBroadcastTask(account, body);
      }
      await onSaved();
    } catch (cause) {
      setError(`保存失败：${String(cause)}`);
    } finally {
      setSaving(false);
    }
  };

  const valid =
    draft.targets.length > 0 &&
    (draft.text.trim().length > 0 || draft.attachment !== null) &&
    /^([01]\d|2[0-3]):[0-5]\d$/.test(draft.timeOfDay) &&
    (draft.scheduleKind === "daily" || draft.weekdays.length > 0);

  return (
    <div className="overlay-backdrop" onClick={onClose}>
      <section
        className="modal broadcast-dialog"
        role="dialog"
        aria-modal="true"
        aria-label={draft.id ? "编辑定时任务" : "新建定时任务"}
        onClick={(event) => event.stopPropagation()}
      >
        <div className="modal-head">
          <h2>{draft.id ? "编辑定时任务" : "新建定时任务"}</h2>
          <button onClick={onClose}>关闭</button>
        </div>

        <div className="modal-body">
          {error && <div className="broadcast-error">{error}</div>}

          <fieldset className="broadcast-schedule">
            <legend>什么时候发</legend>
            <label>
              周期
              <select
                value={draft.scheduleKind}
                onChange={(event) =>
                  onChange({
                    ...draft,
                    scheduleKind: event.target.value as "daily" | "weekly",
                  })
                }
              >
                <option value="daily">每天</option>
                <option value="weekly">每周</option>
              </select>
            </label>

            {draft.scheduleKind === "weekly" && (
              <div className="broadcast-weekdays">
                {WEEKDAY_LABELS.map((day) => {
                  const on = draft.weekdays.includes(day.value);
                  return (
                    <button
                      key={day.value}
                      className={on ? "chip on" : "chip"}
                      onClick={() =>
                        onChange({
                          ...draft,
                          weekdays: on
                            ? draft.weekdays.filter((item) => item !== day.value)
                            : [...draft.weekdays, day.value].sort(),
                        })
                      }
                    >
                      {day.label}
                    </button>
                  );
                })}
              </div>
            )}

            <label>
              时间
              <input
                type="time"
                value={draft.timeOfDay}
                onChange={(event) => onChange({ ...draft, timeOfDay: event.target.value })}
              />
            </label>
          </fieldset>

          <label className="broadcast-field">
            发送内容
            <textarea
              rows={5}
              value={draft.text}
              placeholder="要发送的文字，可以多行"
              onChange={(event) => onChange({ ...draft, text: event.target.value })}
            />
          </label>

          <div className="broadcast-field">
            <span>附件（可选，一次上传，所有群共用）</span>
            {draft.attachment ? (
              <div className="broadcast-attachment">
                <span>
                  {kindText(draft.attachment.kind)}：
                  {draft.attachment.name}
                </span>
                <button onClick={() => onChange({ ...draft, attachment: null })}>移除</button>
              </div>
            ) : (
              <>
                <input
                  ref={fileInput}
                  type="file"
                  hidden
                  onChange={(event) => {
                    const file = event.target.files?.[0];
                    if (file) void upload(file);
                  }}
                />
                <button
                  disabled={uploading || kinds.length === 0}
                  onClick={() => fileInput.current?.click()}
                >
                  {uploading
                    ? "上传中…"
                    : kinds.length === 0
                    ? "当前账号不能发送附件"
                    : "选择图片、视频或文件"}
                </button>
                <small className="muted">
                  上限按账号声明：{limits ? formatLimits(limits) : "读取中…"}
                </small>
              </>
            )}
          </div>

          <div className="broadcast-field">
            <span>发送到哪些群（已选 {draft.targets.length} 个）</span>
            <div className="broadcast-groups-bar">
              <input
                type="search"
                placeholder="搜索群名"
                value={query}
                onChange={(event) => setQuery(event.target.value)}
              />
              <button
                type="button"
                className="chip"
                disabled={visible.length === 0}
                onClick={toggleVisible}
              >
                {visibleAllOn ? `取消全选（${visible.length}）` : `全选（${visible.length}）`}
              </button>
            </div>
            <div className="broadcast-groups">
              {visible.length === 0 && <p className="muted">没有匹配的群</p>}
              {visible.map((group) => {
                const on = draft.targets.includes(group.id);
                return (
                  <label key={group.id} className={on ? "group-row on" : "group-row"}>
                    <input
                      type="checkbox"
                      checked={on}
                      onChange={() => toggleTarget(group.id)}
                    />
                    <span>{group.displayName ?? group.id}</span>
                  </label>
                );
              })}
            </div>
          </div>

          <label className="broadcast-field inline">
            <input
              type="checkbox"
              checked={draft.enabled}
              onChange={(event) => onChange({ ...draft, enabled: event.target.checked })}
            />
            保存后立即启用
          </label>
        </div>

        <div className="modal-foot">
          <button onClick={onClose}>取消</button>
          <button className="primary" disabled={!valid || saving} onClick={() => void save()}>
            {saving ? "保存中…" : "保存"}
          </button>
        </div>
      </section>
    </div>
  );
}
