/**
 * One account's CowAgent channel: where it sends, the key it spends, and which
 * conversations may use it.
 *
 * The page is account-scoped by construction — it is mounted with one account
 * and every request carries that account id — so filling it in for one account
 * cannot touch another's row.
 *
 * The allowlist is picked from the account's own contacts and groups rather than
 * typed, because the stored value has to be exactly the peer id the message will
 * arrive under; a nickname would match nothing. An id can still be added by hand
 * for a group the catalog has not projected yet.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type {
  NativeContact,
  NativeCowagentCall,
  NativeCowagentDiscovery,
  NativeCowagentTestResult,
  NativeGroup,
  NativeWeChatClient,
} from "@agent-wechat/shared";
import { isNativeTombstone } from "@agent-wechat/shared";
import { t } from "./i18n.ts";

/** What the daemon reports back; the key is reported as present, never echoed. */
export type CowagentSettings = {
  enabled: boolean;
  endpoint: string;
  apiKeyPresent: boolean;
  allowlist: string[];
};

type Draft = {
  enabled: boolean;
  endpoint: string;
  /** Empty means "keep the stored key"; the field starts blank on purpose. */
  apiKey: string;
  allowlist: string[];
};

function draftOf(settings: CowagentSettings): Draft {
  return {
    enabled: settings.enabled,
    endpoint: settings.endpoint,
    apiKey: "",
    allowlist: [...settings.allowlist],
  };
}

/**
 * How one search result's source is named.
 *
 * A literal table rather than a computed key: the translation keys are typed, so
 * a template string would not be checked against them and a typo would ship.
 */
function sourceLabel(source: NativeCowagentDiscovery["found"][number]["source"]): string {
  switch (source) {
    case "log":
      return t("cowagentUi.discoverSource.log");
    case "default":
      return t("cowagentUi.discoverSource.default");
    case "scan":
      return t("cowagentUi.discoverSource.scan");
  }
}

/** One picked peer: its id, and how to show it. */
type Peer = { id: string; label: string; group: boolean };

export function CowagentPage({
  client,
  account,
}: {
  client: NativeWeChatClient;
  account: string;
}) {
  const [settings, setSettings] = useState<CowagentSettings | null>(null);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [contacts, setContacts] = useState<Peer[]>([]);
  const [groups, setGroups] = useState<Peer[]>([]);
  const [query, setQuery] = useState("");
  const [manual, setManual] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const abort = useRef<AbortController | null>(null);
  // Two views of one account: the policy being edited, and what the channel has
  // actually done. The log is fetched when its tab is opened rather than with
  // the page, so an account with a long history does not pay for it on every
  // visit.
  const [tab, setTab] = useState<"config" | "log">("config");
  const [calls, setCalls] = useState<NativeCowagentCall[]>([]);
  const [callsLoading, setCallsLoading] = useState(false);
  const [callsError, setCallsError] = useState<string | null>(null);
  const [nextBefore, setNextBefore] = useState<number | null>(null);
  // Which call has its full request and response showing; one at a time keeps
  // a long list readable.
  const [openCall, setOpenCall] = useState<number | null>(null);
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<NativeCowagentTestResult | null>(null);
  // The search's own state. `discovery` holds the last answer, `discoveryError`
  // a request that never produced one — the two failure kinds the page shows
  // differently, because one means "nothing is running" and the other means
  // "the daemon could not answer".
  const [discovering, setDiscovering] = useState(false);
  const [discovery, setDiscovery] = useState<NativeCowagentDiscovery | null>(null);
  const [discoveryError, setDiscoveryError] = useState<string | null>(null);

  const load = useCallback(async () => {
    abort.current?.abort();
    const controller = new AbortController();
    abort.current = controller;
    try {
      const current = await client.cowagentSettings(account, controller.signal);
      setSettings(current);
      setDraft(draftOf(current));
      setError(null);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setLoading(false);
    }
  }, [client, account]);

  useEffect(() => {
    void load();
    return () => abort.current?.abort();
  }, [load]);

  // `more` appends the next page; a plain call replaces the list, which is what
  // both a refresh and the first open of the tab want.
  const loadCalls = useCallback(
    async (more = false) => {
      setCallsLoading(true);
      setCallsError(null);
      try {
        const page = await client.cowagentCalls(account, {
          ...(more && nextBefore !== null ? { before: nextBefore } : {}),
        });
        setCalls((current) => (more ? [...current, ...page.items] : page.items));
        setNextBefore(page.nextBefore);
      } catch (cause) {
        setCallsError(cause instanceof Error ? cause.message : String(cause));
      } finally {
        setCallsLoading(false);
      }
    },
    [client, account, nextBefore],
  );

  // Load once when the log is first opened; after that refreshing is explicit,
  // so scrolling and expanding do not trigger surprise reloads.
  useEffect(() => {
    if (tab === "log") void loadCalls();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [tab]);


  // Peers come from the catalog the account already has, so the stored id is the
  // same string a message will carry.
  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();
    void (async () => {
      try {
        const [contactPage, groupPage] = await Promise.all([
          client.contacts(account, { limit: 200 }, controller.signal),
          client.groups(account, { limit: 200 }, controller.signal),
        ]);
        if (cancelled) return;
        // A page also carries tombstones for rows that were deleted; a deleted
        // contact is not a destination, so it is not offered as one.
        setContacts(
          contactPage.items
            .filter((item): item is NativeContact => !isNativeTombstone(item))
            .map((item) => ({
              id: item.id,
              label: item.displayName || item.id,
              group: false,
            })),
        );
        setGroups(
          groupPage.items
            .filter((item): item is NativeGroup => !isNativeTombstone(item))
            .map((item) => ({
              id: item.id,
              // NativeGroup puts the remark-else-name label in displayName; it has no
              // `name`, so reading one showed the id twice.
              label: item.displayName || item.id,
              group: true,
            })),
        );
      } catch {
        // A catalog that cannot be read leaves the manual id field as the way in;
        // it must not stop the settings from loading.
      }
    })();
    return () => controller.abort();
  }, [client, account]);

  const allPeers = useMemo(() => [...groups, ...contacts], [groups, contacts]);
  const picked = useMemo(() => {
    const byId = new Map(allPeers.map((peer) => [peer.id, peer]));
    return (draft?.allowlist ?? []).map(
      (id): Peer => byId.get(id) ?? { id, label: id, group: id.includes("@chatroom") },
    );
  }, [draft?.allowlist, allPeers]);

  const candidates = useMemo(() => {
    const chosen = new Set(draft?.allowlist ?? []);
    const needle = query.trim().toLowerCase();
    return allPeers
      .filter((peer) => !chosen.has(peer.id))
      .filter(
        (peer) =>
          !needle ||
          peer.id.toLowerCase().includes(needle) ||
          peer.label.toLowerCase().includes(needle),
      )
      .slice(0, 60);
  }, [allPeers, draft?.allowlist, query]);

  function update(patch: Partial<Draft>) {
    setDraft((current) => (current ? { ...current, ...patch } : current));
    setNotice(null);
  }

  function addPeer(peer: Peer) {
    if (!draft || draft.allowlist.includes(peer.id)) return;
    update({ allowlist: [...draft.allowlist, peer.id] });
  }

  function removePeer(id: string) {
    if (!draft) return;
    update({ allowlist: draft.allowlist.filter((item) => item !== id) });
  }

  function addManual() {
    const id = manual.trim();
    if (!id) return;
    addPeer({ id, label: id, group: id.includes("@chatroom") });
    setManual("");
  }

  // Look for the CowAgent backend on this machine.
  //
  // The address goes into the draft and nowhere else: a search can turn up an
  // instance the operator did not mean to point at, so nothing is saved until
  // they press save. One address fills the field; several are offered as a
  // choice, because guessing between them would hide that there was a choice.
  async function runDiscovery() {
    if (!draft) return;
    setDiscovering(true);
    setDiscovery(null);
    setDiscoveryError(null);
    try {
      const result = await client.discoverCowagent(account);
      setDiscovery(result);
      if (result.found.length === 1) {
        update({ endpoint: result.found[0].endpoint });
      }
    } catch (cause) {
      // A refused or failed search is its own outcome, not "nothing found":
      // the operator has to know the difference to decide what to do next.
      setDiscoveryError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setDiscovering(false);
    }
  }

  // Try the configuration without keeping it. Nothing here writes: the stored
  // policy is what it was before the click, which is the point of a test.
  async function runTest() {
    if (!draft) return;
    setTesting(true);
    setTestResult(null);
    try {
      const result = await client.testCowagent(account, {
        endpoint: draft.endpoint,
        // An untouched key box means "use the stored key", exactly as saving
        // treats it.
        ...(draft.apiKey.trim() ? { apiKey: draft.apiKey.trim() } : {}),
      });
      setTestResult(result);
      // The daemon logs the test like any other call, so an open log shows it.
      if (tab === "log") void loadCalls();
    } catch (cause) {
      // A rejected request (bad address, no key stored) is still an answer the
      // operator needs to see, so it lands in the same panel as the others.
      setTestResult({
        ok: false,
        error: cause instanceof Error ? cause.message : String(cause),
        durationMs: 0,
      });
    } finally {
      setTesting(false);
    }
  }

  async function save() {
    if (!draft) return;
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      // An untouched key field means "keep the stored one"; clearing the stored
      // key is a separate, explicit action.
      const saved = await client.replaceCowagentSettings(account, {
        enabled: draft.enabled,
        endpoint: draft.endpoint,
        allowlist: draft.allowlist,
        ...(draft.apiKey.trim() ? { apiKey: draft.apiKey.trim() } : {}),
      });
      setSettings(saved);
      setDraft(draftOf(saved));
      setNotice(t("cowagentUi.saved"));
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setSaving(false);
    }
  }

  async function clearKey() {
    if (!draft) return;
    setSaving(true);
    setError(null);
    try {
      const saved = await client.replaceCowagentSettings(account, {
        enabled: draft.enabled,
        endpoint: draft.endpoint,
        allowlist: draft.allowlist,
        apiKey: "",
      });
      setSettings(saved);
      setDraft(draftOf(saved));
      setNotice(t("cowagentUi.keyCleared"));
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setSaving(false);
    }
  }

  if (loading) {
    return (
      <section className="broadcast-page">
        <p className="broadcast-sub">{t("cowagentUi.loading")}</p>
      </section>
    );
  }
  if (!draft || !settings) {
    return (
      <section className="broadcast-page">
        <p className="broadcast-error">{error ?? t("cowagentUi.loadFailed")}</p>
      </section>
    );
  }

  // What the daemon will actually do with the draft as it stands, so a
  // half-filled page says so before anybody sends a message.
  const missing: string[] = [];
  if (!draft.endpoint.trim()) missing.push(t("cowagentUi.missingEndpoint"));
  if (!draft.apiKey.trim() && !settings.apiKeyPresent) missing.push(t("cowagentUi.missingKey"));
  if (draft.allowlist.length === 0) missing.push(t("cowagentUi.missingAllowlist"));
  const active = draft.enabled && missing.length === 0;

  return (
    <section className="broadcast-page">
      <header className="broadcast-head">
        <div>
          <h2>{t("cowagentUi.title")}</h2>
          <p className="broadcast-sub">{t("cowagentUi.subtitle")}</p>
        </div>
        <div className="broadcast-actions">
          <button type="button" onClick={() => void load()} disabled={saving}>
            {t("cowagentUi.reload")}
          </button>
          <button type="button" onClick={() => void save()} disabled={saving}>
            {saving ? t("cowagentUi.saving") : t("cowagentUi.save")}
          </button>
        </div>
      </header>

      <div className="new-chat-tabs" role="tablist" aria-label={t("cowagentUi.title")}>
        <button
          role="tab"
          aria-selected={tab === "config"}
          onClick={() => setTab("config")}
        >
          {t("cowagentUi.tabConfig")}
        </button>
        <button role="tab" aria-selected={tab === "log"} onClick={() => setTab("log")}>
          {t("cowagentUi.tabLog")}
        </button>
      </div>

      {error && <p className="broadcast-error">{error}</p>}
      {notice && <p className="broadcast-sub">{notice}</p>}

      {tab === "log" && (
        <section className="cowagent-log">
          <div className="cowagent-log-tools">
            <button type="button" onClick={() => void loadCalls()} disabled={callsLoading}>
              {t("cowagentUi.refresh")}
            </button>
            <span className="broadcast-sub">{t("cowagentUi.logHint")}</span>
          </div>

          {callsLoading && calls.length === 0 && (
            <p className="broadcast-sub">{t("cowagentUi.logLoading")}</p>
          )}

          {callsError && (
            <>
              <p className="broadcast-error">{t("cowagentUi.logLoadFailed")}: {callsError}</p>
              <button type="button" onClick={() => void loadCalls()}>
                {t("cowagentUi.retry")}
              </button>
            </>
          )}

          {!callsLoading && !callsError && calls.length === 0 && (
            <p className="broadcast-sub">{t("cowagentUi.empty")}</p>
          )}

          {calls.length > 0 && (
            <ul className="cowagent-calls">
              {calls.map((call) => {
                const open = openCall === call.id;
                return (
                  <li key={call.id} className={`cowagent-call ${call.status}`}>
                    <button
                      type="button"
                      className="cowagent-call-head"
                      aria-expanded={open}
                      onClick={() => setOpenCall(open ? null : call.id)}
                    >
                      <span className="when">{new Date(call.createdAt).toLocaleString()}</span>
                      <span className={`badge ${call.status}`}>
                        {call.status === "ok"
                          ? t("cowagentUi.statusOk")
                          : t("cowagentUi.statusFailed")}
                      </span>
                      <span className="badge source">
                        {call.source === "test"
                          ? t("cowagentUi.sourceTest")
                          : t("cowagentUi.sourceReply")}
                      </span>
                      <span className="ms">
                        {t("cowagentUi.duration", { ms: String(call.durationMs) })}
                      </span>
                      {call.threadId && <code className="thread">{call.threadId}</code>}
                      <span className="chevron">
                        {open ? t("cowagentUi.hideDetail") : t("cowagentUi.showDetail")}
                      </span>
                    </button>
                    {open && (
                      <div className="cowagent-call-body">
                        <div className="field">
                          <b>{t("cowagentUi.requestLabel")}</b>
                          <pre>{call.requestText}</pre>
                        </div>
                        {call.responseText != null && (
                          <div className="field">
                            <b>{t("cowagentUi.responseLabel")}</b>
                            <pre>{call.responseText}</pre>
                          </div>
                        )}
                        {call.error != null && (
                          <div className="field error">
                            <b>{t("cowagentUi.errorLabel")}</b>
                            <pre>{call.error}</pre>
                          </div>
                        )}
                        <div className="field">
                          <b>{t("cowagentUi.endpoint")}</b>
                          <code>{call.endpoint}</code>
                        </div>
                      </div>
                    )}
                  </li>
                );
              })}
            </ul>
          )}

          {nextBefore !== null && (
            <button
              type="button"
              className="cowagent-more"
              onClick={() => void loadCalls(true)}
              disabled={callsLoading}
            >
              {callsLoading ? t("cowagentUi.logLoading") : t("cowagentUi.loadMore")}
            </button>
          )}
        </section>
      )}

      {tab === "config" && (
      <>
      <div className="cowagent-grid">
        <label className="cowagent-field">
          <span>{t("cowagentUi.enabled")}</span>
          <input
            type="checkbox"
            checked={draft.enabled}
            onChange={(event) => update({ enabled: event.target.checked })}
          />
          <em>{t("cowagentUi.enabledHint")}</em>
        </label>

        <div className="cowagent-field">
          <span>{t("cowagentUi.endpoint")}</span>
          <div className="cowagent-key">
            <input
              type="text"
              value={draft.endpoint}
              placeholder="http://127.0.0.1:9876"
              onChange={(event) => update({ endpoint: event.target.value })}
            />
            <button type="button" onClick={() => void runDiscovery()} disabled={discovering || saving}>
              {discovering ? t("cowagentUi.discovering") : t("cowagentUi.discover")}
            </button>
          </div>
          <em>{t("cowagentUi.endpointHint")}</em>
          {discoveryError != null && (
            <em className="error">
              {t("cowagentUi.discoverFailed")}: {discoveryError}
            </em>
          )}
          {discovery != null && discovery.found.length === 0 && (
            <em className="error">
              {t("cowagentUi.discoverNone", {
                scanned: String(discovery.scanned),
                ms: String(discovery.elapsedMs),
              })}
            </em>
          )}
          {discovery != null && discovery.found.length === 1 && (
            <em>
              {t("cowagentUi.discoverOne", {
                endpoint: discovery.found[0].endpoint,
                source: sourceLabel(discovery.found[0].source),
              })}
            </em>
          )}
          {discovery != null && discovery.found.length > 1 && (
            <div className="cowagent-missing">
              <strong>{t("cowagentUi.discoverMany")}</strong>
              <ul>
                {discovery.found.map((candidate) => (
                  <li key={candidate.endpoint}>
                    <button
                      type="button"
                      onClick={() => update({ endpoint: candidate.endpoint })}
                      disabled={candidate.endpoint === draft.endpoint}
                    >
                      {candidate.endpoint}
                    </button>{" "}
                    <span>{sourceLabel(candidate.source)}</span>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>

        <div className="cowagent-field">
          <span>{t("cowagentUi.apiKey")}</span>
          <div className="cowagent-key">
            <input
              type="password"
              value={draft.apiKey}
              autoComplete="off"
              placeholder={
                settings.apiKeyPresent
                  ? t("cowagentUi.keyStored")
                  : t("cowagentUi.keyPlaceholder")
              }
              onChange={(event) => update({ apiKey: event.target.value })}
            />
            {settings.apiKeyPresent && (
              <button type="button" className="danger" onClick={() => void clearKey()} disabled={saving}>
                {t("cowagentUi.clearKey")}
              </button>
            )}
          </div>
          <em>{t("cowagentUi.apiKeyHint")}</em>
        </div>
      </div>

      <div className="cowagent-missing">
        <strong>{active ? t("cowagentUi.stateActive") : t("cowagentUi.stateInactive")}</strong>
        {!active && missing.length > 0 && <> — {missing.join(" · ")}</>}
      </div>

      <div className="cowagent-test">
        <button
          type="button"
          onClick={() => void runTest()}
          disabled={testing || !draft.endpoint.trim()}
        >
          {testing ? t("cowagentUi.testing") : t("cowagentUi.testRun")}
        </button>
        <em>{t("cowagentUi.testHint")}</em>
        {!draft.endpoint.trim() && <em>{t("cowagentUi.testNeedsEndpoint")}</em>}
        {testResult && (
          <div className={`cowagent-test-result ${testResult.ok ? "ok" : "failed"}`}>
            <strong>
              {testResult.ok ? t("cowagentUi.testOk") : t("cowagentUi.testFailed")}
            </strong>
            <span>{t("cowagentUi.duration", { ms: String(testResult.durationMs) })}</span>
            {testResult.response != null && <pre>{testResult.response}</pre>}
            {testResult.error != null && <pre className="error">{testResult.error}</pre>}
          </div>
        )}
      </div>

      <h3 className="cowagent-section">{t("cowagentUi.allowlist")}</h3>
      <p className="broadcast-sub">{t("cowagentUi.allowlistHint")}</p>

      <div className="cowagent-picked">
        {picked.length === 0 && <span className="broadcast-sub">{t("cowagentUi.nonePicked")}</span>}
        {picked.map((peer) => (
          <span key={peer.id} className={`cowagent-chip ${peer.group ? "group" : ""}`}>
            <b>{peer.group ? t("cowagentUi.group") : t("cowagentUi.contact")}</b>
            {peer.label}
            <code>{peer.id}</code>
            <button
              type="button"
              aria-label={t("cowagentUi.remove", { id: peer.id })}
              onClick={() => removePeer(peer.id)}
            >
              ×
            </button>
          </span>
        ))}
      </div>

      <div className="cowagent-add">
        <input
          type="text"
          value={query}
          placeholder={t("cowagentUi.searchPlaceholder")}
          onChange={(event) => setQuery(event.target.value)}
        />
        <input
          type="text"
          value={manual}
          placeholder={t("cowagentUi.manualPlaceholder")}
          onChange={(event) => setManual(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter") addManual();
          }}
        />
        <button type="button" onClick={addManual} disabled={!manual.trim()}>
          {t("cowagentUi.addId")}
        </button>
      </div>

      <div className="cowagent-candidates">
        {candidates.map((peer) => (
          <button
            key={peer.id}
            type="button"
            className={`cowagent-candidate ${peer.group ? "group" : ""}`}
            onClick={() => addPeer(peer)}
          >
            <b>{peer.group ? t("cowagentUi.group") : t("cowagentUi.contact")}</b>
            <span>{peer.label}</span>
            <code>{peer.id}</code>
          </button>
        ))}
        {candidates.length === 0 && query.trim() !== "" && (
          <span className="broadcast-sub">{t("cowagentUi.noMatch")}</span>
        )}
      </div>
      </>
      )}
    </section>
  );
}
