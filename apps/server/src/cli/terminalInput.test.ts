import { describe, expect, it } from "vite-plus/test";

import { findDetach, splitTerminalReplies } from "./terminalInput.ts";

const replies = (input: string) =>
  splitTerminalReplies(input)
    .filter((segment) => segment.reply)
    .map((segment) => segment.data);

describe("splitTerminalReplies", () => {
  it("marks answers no key produces", () => {
    for (const answer of [
      "\x1b[?62;22c",
      "\x1b[>1;10;0c",
      "\x1b[?2004;1$y",
      "\x1b[?1u",
      "\x1b[?997;1n",
      "\x1b[4;600;800t",
      "\x1b[24;80R",
      "\x1b]11;rgb:0000/0000/0000\x1b\\",
      "\x1b]10;rgb:ffff/ffff/ffff\x07",
      "\x1bP>|ghostty 1.2\x1b\\",
      "\x1b[0n",
      "\x1b[48;30;100;600;1000t",
      "\x1b[1t",
      "\x1b[?24;80;1R",
      "\x1b_Gi=31;OK\x1b\\",
    ]) {
      expect(splitTerminalReplies(answer)).toEqual([{ data: answer, reply: true }]);
    }
  });

  it("keeps keystrokes as typed input", () => {
    for (const keys of [
      "ls -la\r",
      "\x1b[A", // up
      "\x1b[1;5C", // ctrl-right
      "\x1b[13;5u", // kitty: ctrl-enter
      "\x1b[1;2R", // shift-F3 in xterm's encoding
      "\x1bP", // alt-shift-p
      "\x1b]", // alt-]
      "\x1b_", // alt-_
      "\x1b[2n", // not a status answer
      "\x1b[200~pasted\x1b[201~",
    ]) {
      expect(splitTerminalReplies(keys)).toEqual([{ data: keys, reply: false }]);
    }
  });

  it("splits a chunk that mixes typing and answers, in order", () => {
    expect(splitTerminalReplies("ab\x1b[?62c\x1b[5;1Rcd")).toEqual([
      { data: "ab", reply: false },
      { data: "\x1b[?62c", reply: true },
      { data: "\x1b[5;1R", reply: true },
      { data: "cd", reply: false },
    ]);
  });

  it("returns nothing for nothing", () => {
    expect(splitTerminalReplies("")).toEqual([]);
    expect(replies("plain")).toEqual([]);
  });
});

describe("findDetach", () => {
  it("finds Ctrl-] as a byte and in the kitty keyboard protocol", () => {
    expect(findDetach("ab\x1d")).toBe(2);
    expect(findDetach("ab\x1b[93;5u")).toBe(2);
    expect(findDetach("\x1b[93;5:1u")).toBe(0); // press, with event types reported
    expect(findDetach("\x1b[93;69u")).toBe(0); // caps lock on
    expect(findDetach("\x1b[93;5;29u")).toBe(0); // with associated text
  });

  it("ignores other keys and other modifiers", () => {
    expect(findDetach("plain")).toBe(-1);
    expect(findDetach("\x1b[93u")).toBe(-1); // ] alone
    expect(findDetach("\x1b[93;7u")).toBe(-1); // ctrl-alt-]
    expect(findDetach("\x1b[93;5:3u")).toBe(-1); // release
    expect(findDetach("\x1b[193;5u")).toBe(-1);
  });

  it("returns the earliest of both forms", () => {
    expect(findDetach("x\x1b[93;5uy\x1d")).toBe(1);
    expect(findDetach("x\x1dy\x1b[93;5u")).toBe(1);
  });
});
