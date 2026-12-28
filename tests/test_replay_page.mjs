// The sentence at the top of the replay page, from the page's own script. Needs only Node:
//   node --test tests/test_replay_page.mjs
// test_answers.py checks that replay_page.json holds what the tables and `asof` really say.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const read = (path) => readFileSync(new URL(path, import.meta.url), "utf8");
const script = read("../src/outage_ledger/replay.html").match(/<script>(.*?)<\/script>/s)[1];
const { data, asof } = JSON.parse(read("replay_page.json"));

/** Just enough of a browser: elements that only remember their text. */
function open(data) {
  const element = () => ({
    textContent: "", style: {}, dataset: {}, clientWidth: 800,
    append(...nodes) { for (const node of nodes) this.textContent += node.textContent ?? node; },
    replaceChildren() { this.textContent = ""; },
    setAttribute() {},
    get parentElement() { return this; },
  });
  const known = { data: Object.assign(element(), { textContent: JSON.stringify(data) }) };
  const document = {
    getElementById: (id) => (known[id] ??= element()),
    createElement: element, createElementNS: element, querySelector: element,
    querySelectorAll: () => [],
  };
  const page = vm.createContext({ document, ResizeObserver: class { observe() {} } });
  vm.runInContext(script, page);
  return (time) => { page.go(Date.parse(time)); return [known.told.textContent, known.source.textContent]; };
}

const at = open(data);

test("two overlapping notices: the lowest MW, until it changes", () => {
  assert.equal(at("2026-10-24T07:00:00Z")[0], "At 07:00 on 24 Oct, readers were told: 100 MW available until 10:00.");
  const [told, source] = at("2026-10-24T11:00:00Z");
  assert.equal(told, "At 11:00 on 24 Oct, readers were told: 80 MW available until 25 Oct 03:00.");
  assert.match(source, /^Notice …ERLAP, revision 1, .* One of 2 notices about this time\.$/);
});

test("an outage profile: the step that holds now", () => {
  assert.equal(at("2026-10-26T17:00:00Z")[0], "At 17:00 on 26 Oct, readers were told: 70 MW from 18:00 until 19:00.");
  assert.equal(at("2026-10-26T18:30:00Z")[0], "At 18:30 on 26 Oct, readers were told: 70 MW available until 19:00.");
  assert.equal(at("2026-10-26T21:00:00Z")[0], "At 21:00 on 26 Oct, readers were told: 90 MW available until 22:00.");
});

test("the same MW as asof at every compared moment", () => {
  assert.equal(Object.keys(asof).length, 7);
  for (const [time, mw] of Object.entries(asof)) assert.match(at(time)[0], new RegExp(`told: ${mw} MW `), time);
});

test("a step cut off by the page's end is not given a final end", () => {
  const short = open({ ...data, end: "2026-10-26T19:45:00Z" });
  assert.equal(short("2026-10-26T19:30:00Z")[0], "At 19:30 on 26 Oct, readers were told: 40 MW available until at least 20:00.");
});
