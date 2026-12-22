// size: 2000x1050
// out: images/stage4/offsets_and_time/eleven_oclock.png
// Reader gets: one moment in time is a separate offset in each partition.
const W1 = 140, H1 = 130, CUT = 1000;
const row = (p, y, first) => {
  text('partition ' + p, 60, y + 80, 44, 'start');
  text('...', 340, y + 80, 56);
  highlight(CUT + 8, y + 8, W1 - 16, H1 - 16);
  for (let i = -3; i < 4; i++) { rect(CUT + i * W1, y, W1, H1); text(String(first + i), CUT + (i + 0.5) * W1, y + 82, 46); }
  text('...', CUT + 4 * W1 + 80, y + 80, 56);
};
text('topic start-from-time', 60, 70, 48, 'start');
row(0, 230, 118);
row(1, 450, 117);
row(2, 670, 117);
line(CUT, 150, CUT, 850, { stroke: BLUE, strokeWidth: 6, strokeLineDash: [20, 14], roughness: 0.6 });
text('11:00 UTC', CUT, 130, 48);
text('before', CUT - 40, 200, 40, 'end', GREY);
text('11:00 or later', CUT + 40, 200, 40, 'start', GREY);
text('offsets_for_times answers: 118, 117, 117', 60, 960, 44, 'start');
signature();
