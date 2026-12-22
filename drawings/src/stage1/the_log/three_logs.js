// size: 2000x1100
// out: images/stage1/the_log/three_logs.png
// Reader gets: a topic is three separate logs, each counts from 0, and readers keep their own place.
const X = 340, W1 = 120, H1 = 130;
const row = (p, y, last) => {
  text('partition ' + p, 50, y + 80, 44, 'start');
  [0, 1, 2, 3, 4, 5].forEach(i => { rect(X + i * W1, y, W1, H1); text(String(i), X + (i + 0.5) * W1, y + 82, 46); });
  text('...', X + 6.5 * W1, y + 82, 56);
  [last - 2, last - 1, last].forEach((n, i) => { rect(X + (7 + i) * W1, y, W1, H1); text(String(n), X + (7.5 + i) * W1, y + 82, 46); });
};
text('topic seek-replay', 50, 80, 48, 'start');
highlight(X + 10 * W1 + 8, 158, W1 - 16, H1 - 16);
row(0, 150, 124);
row(1, 420, 123);
row(2, 800, 123);
rect(X + 10 * W1, 150, W1, H1, { strokeLineDash: [12, 10] });
text('125', X + 10.5 * W1, 232, 46, 'middle', GREY);
arrow([[1420, 90], [1530, 100], [X + 10.5 * W1, 140]], {});
text('next message: offset 125, the high watermark', 1400, 80, 40, 'end');
arrow([[X + 2.5 * W1, 660], [X + 2.5 * W1, 565]], { stroke: BLUE });
text('revenue table', X + 2.5 * W1, 710, 40);
text('at offset 2', X + 2.5 * W1, 755, 40, 'middle', GREY);
arrow([[X + 8.5 * W1, 660], [X + 8.5 * W1, 565]], {});
text('alerts', X + 8.5 * W1, 710, 40);
text('at offset 122', X + 8.5 * W1, 755, 40, 'middle', GREY);
text('offsets count from 0 in every partition', 50, 1035, 40, 'start', GREY);
signature();
