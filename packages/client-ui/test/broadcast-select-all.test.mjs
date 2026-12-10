import test from "node:test";
import assert from "node:assert/strict";
import { allVisibleSelected, toggleVisibleTargets } from "../src/broadcast-targets.ts";

const groups = ["a@chatroom", "b@chatroom", "c@chatroom"].map((id) => ({ id }));

test("全选把可见项并进 targets，不重复、保留原先已选的", () => {
  assert.deepEqual(toggleVisibleTargets(groups, ["x@chatroom"], false), [
    "x@chatroom",
    "a@chatroom",
    "b@chatroom",
    "c@chatroom",
  ]);
  // 已在 targets 里的可见项不会被加两次
  assert.deepEqual(toggleVisibleTargets(groups, ["a@chatroom"], false), [
    "a@chatroom",
    "b@chatroom",
    "c@chatroom",
  ]);
});

test("取消全选只剔除可见项，搜索过滤掉的群原样保留", () => {
  // 搜索过滤后可见的只有 a、b；hidden 和 c 都是看不见的，取消全选后必须原样保留
  const targets = ["hidden@chatroom", "a@chatroom", "b@chatroom", "c@chatroom"];
  assert.deepEqual(toggleVisibleTargets(groups.slice(0, 2), targets, true), [
    "hidden@chatroom",
    "c@chatroom",
  ]);
});

test("搜索后再全选，只勾匹配项，看不见的群不受影响", () => {
  const visible = groups.filter((g) => g.id.startsWith("a"));
  assert.deepEqual(toggleVisibleTargets(visible, ["b@chatroom"], false), [
    "b@chatroom",
    "a@chatroom",
  ]);
});

test("可见列表为空时视为未全选，全选也不改动 targets", () => {
  assert.equal(allVisibleSelected([], ["a@chatroom"]), false);
  assert.deepEqual(toggleVisibleTargets([], ["a@chatroom"], false), ["a@chatroom"]);
});

test("allVisibleSelected：全部在才算全选，部分选不算", () => {
  assert.equal(allVisibleSelected(groups, ["a@chatroom", "b@chatroom", "c@chatroom"]), true);
  assert.equal(allVisibleSelected(groups, ["a@chatroom", "b@chatroom"]), false);
  // 可见项全选了，另外还多选了看不见的，也算全选
  assert.equal(
    allVisibleSelected(groups, ["a@chatroom", "b@chatroom", "c@chatroom", "z@chatroom"]),
    true,
  );
});
