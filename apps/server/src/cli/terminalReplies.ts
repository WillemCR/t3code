/**
 * A native terminal answers a program's queries on the same input stream as typing. Marking the
 * answers as replies lets the server keep one renderer's, when several are attached. Only
 * sequences no key produces count: anything uncertain stays typed input, which at worst answers
 * twice, while a keystroke taken for a reply could be dropped.
 */
export interface InputSegment {
  readonly data: string;
  readonly reply: boolean;
}

const REPLY_PATTERN = new RegExp(
  [
    "\\x1b\\[[?>][0-9;]*c", // DA1, DA2
    "\\x1b\\[\\??[0-9;]+\\$y", // DECRQM
    "\\x1b\\[\\?[0-9]+u", // kitty keyboard flags
    "\\x1b\\[\\?[0-9;]+n", // private DSR, e.g. the color scheme report
    "\\x1b\\[[0-9]+;[0-9]+;[0-9]+t", // window size reports
    "\\x1b\\[([0-9]+);([0-9]+)R", // cursor position report, see below
    "\\x1b\\][^\\x07\\x1b]*(?:\\x07|\\x1b\\\\)", // OSC answers, terminated
    "\\x1bP[^\\x1b]*\\x1b\\\\", // DCS answers (XTVERSION, DECRQSS), terminated
  ].join("|"),
  "g",
);

/** xterm's modified F3 is CSI 1;<modifier>R, which reads like a cursor report at row 1. */
const isModifiedF3 = (row: string, column: string) =>
  row === "1" && Number(column) >= 2 && Number(column) <= 16;

export const splitTerminalReplies = (input: string): ReadonlyArray<InputSegment> => {
  const segments: Array<InputSegment> = [];
  let typedFrom = 0;
  for (const match of input.matchAll(REPLY_PATTERN)) {
    const [whole, row, column] = match;
    if (row !== undefined && column !== undefined && isModifiedF3(row, column)) continue;
    if (match.index > typedFrom) {
      segments.push({ data: input.slice(typedFrom, match.index), reply: false });
    }
    segments.push({ data: whole, reply: true });
    typedFrom = match.index + whole.length;
  }
  if (typedFrom < input.length) segments.push({ data: input.slice(typedFrom), reply: false });
  return segments;
};
