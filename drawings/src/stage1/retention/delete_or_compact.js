// size: 2000x1000
// out: images/stage1/retention/delete_or_compact.png
// Reader gets: delete drops old messages by age, compact drops older messages of the same key.
const X = 420, W1 = 180, H1 = 140;
const cross = (x, y) => { const o = { stroke: GREY, strokeWidth: 2 }; line(x + 25, y + 20, x + W1 - 25, y + H1 - 20, o); line(x + W1 - 25, y + 20, x + 25, y + H1 - 20, o); };
text('delete', 70, 240, 56, 'start');
highlight(X + 5 * W1 + 8, 168, 3 * W1 - 16, H1 - 16);
[0, 1, 2, 3, 4, 5, 6, 7].forEach(i => {
  const x = X + i * W1;
  rect(x, 160, W1, H1);
  text(String(i), x + W1 / 2, 355, 40, 'middle', GREY);
  if (i < 5) cross(x, 160);
});
text('too old: removed', X + 2.5 * W1, 120, 44);
text('still here', X + 6.5 * W1, 120, 44);
text('compact', 70, 690, 56, 'start');
['A', 'B', 'A', 'C', 'A'].forEach((k, i) => {
  const x = X + i * W1;
  rect(x, 610, W1, H1);
  text('key ' + k, x + W1 / 2, 695, 46);
  text(String(i), x + W1 / 2, 805, 40, 'middle', GREY);
  if (i === 0 || i === 2) cross(x, 610);
});
text('a newer A exists: removed', X + 2.5 * W1, 560, 44);
text('offsets never change', X, 900, 40, 'start', GREY);
signature();
