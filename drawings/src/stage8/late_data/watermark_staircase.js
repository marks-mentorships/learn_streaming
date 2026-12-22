// size: 2000x1200
// out: images/stage8/late_data/watermark_staircase.png
// Reader gets: the watermark only goes up, and an event is late only when its window has already closed.
const Y = m => 940 - (m - 0) * 35;          // m = minutes after 09:00
const X = i => 370 + i * 260;
// axes
arrow([[220, 1000], [220, 100]], {});
arrow([[220, 1000], [1800, 1000]], {});
text('event time', 240, 90, 40, 'start');
text('order of arrival', 1800, 1110, 40, 'end');
[0, 5, 10, 15, 20].forEach(m => { line(206, Y(m), 234, Y(m)); text('09:' + String(m).padStart(2, '0'), 190, Y(m) + 14, 40, 'end'); });
line(240, Y(15), 1750, Y(15), { strokeWidth: 2.2, stroke: GREY, strokeLineDash: [14, 12] });
text('end of', 260, Y(15) + 48, 36, 'start', GREY);
text('window 09:00', 260, Y(15) + 92, 36, 'start', GREY);
// watermark staircase, allowed lateness 0
const wm = [1, 16, 16, 20, 20];
wm.forEach((m, i) => {
  line(X(i) - 130, Y(m), X(i) + 130, Y(m), { stroke: BLUE, strokeWidth: 6 });
  if (i && wm[i - 1] !== m) line(X(i) - 130, Y(wm[i - 1]), X(i) - 130, Y(m), { stroke: BLUE, strokeWidth: 6 });
});
text('watermark', X(4) + 130, Y(20) - 30, 44, 'end', BLUE);
// events
highlight(X(2) - 90, Y(14) - 45, 180, 90);
[1, 16, 14, 20, 17].forEach((m, i) => {
  ell(X(i), Y(m), 30, 30, { fill: INK, fillStyle: 'solid' });
  text('09:' + String(m).padStart(2, '0'), X(i), 1055, 40);
});
ell(X(2), Y(14), 120, 100, { strokeWidth: 4 });
text('late: window 09:00', X(2), Y(14) + 115, 40);
text('has closed', X(2), Y(14) + 160, 40);
text('below the line, but', X(4), Y(17) + 115, 40);
text('counted: window 09:15', X(4), Y(17) + 160, 40);
text('is still open', X(4), Y(17) + 205, 40);
signature();
