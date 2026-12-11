import test from "node:test";
import assert from "node:assert/strict";
import { selectableGroups } from "../src/broadcast-targets.ts";

test("已退群（isInGroup=false）不进入候选列表", () => {
  const groups = [
    { id: "in@chatroom", isInGroup: true },
    { id: "left@chatroom", isInGroup: false },
    { id: "unknown@chatroom", isInGroup: null },
    { id: "absent@chatroom" },
  ];
  assert.deepEqual(
    selectableGroups(groups).map((g) => g.id),
    ["in@chatroom", "unknown@chatroom", "absent@chatroom"],
  );
});

test("状态读不出来时保留候选——不知道不等于已退", () => {
  // null / 缺字段都可能是老服务端或读不到的那一行；当成已退会把整张名单清空。
  const groups = [{ id: "a@chatroom", isInGroup: null }, { id: "b@chatroom" }];
  assert.equal(selectableGroups(groups).length, 2);
});

test("全部已退时得到空列表，而不是保留旧的", () => {
  const groups = [
    { id: "a@chatroom", isInGroup: false },
    { id: "b@chatroom", isInGroup: false },
  ];
  assert.deepEqual(selectableGroups(groups), []);
});

test("过滤不改变顺序，也不改动原数组", () => {
  const groups = [
    { id: "c@chatroom", isInGroup: true },
    { id: "x@chatroom", isInGroup: false },
    { id: "a@chatroom", isInGroup: true },
  ];
  const copy = [...groups];
  assert.deepEqual(
    selectableGroups(groups).map((g) => g.id),
    ["c@chatroom", "a@chatroom"],
  );
  assert.deepEqual(groups, copy);
});