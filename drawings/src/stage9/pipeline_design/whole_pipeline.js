// size: 2000x1100
// out: images/stage9/pipeline_design/whole_pipeline.png
// Reader gets: offsets are committed last, so a crash in any gap only causes a harmless repeat.
const bolt = (x, y) => arrow([[x + 14, y - 44], [x - 14, y + 4], [x + 14, y - 4], [x - 12, y + 42]], { stroke: BLUE, strokeWidth: 5 });
const Y = 420;

text('booking-pipeline', 210, Y - 140, 40);
[0, 1, 2].forEach(p => {
  const y = Y - 105 + p * 80;
  text('p' + p, 45, y + 45, 36, 'middle', GREY);
  [0, 1, 2, 3].forEach(i => { rect(80 + i * 75, y, 75, 65); text(String(i), 117 + i * 75, y + 45, 34); });
  text('...', 410, y + 40, 34);
});
arrow([[440, Y + 15], [490, Y + 15], [535, Y + 15]], {});

rect(540, Y - 55, 220, 140);
text('decode', 650, Y + 30, 46);

highlight(1650, Y - 45, 290, 120);
rect(1645, Y - 55, 300, 140);
text('commit', 1795, Y + 5, 44);
text('offsets last', 1795, Y + 60, 44);

arrow([[765, Y + 15], [900, Y + 15], [1085, Y + 15]], {});
rect(1090, Y - 170, 370, 370);
text('DuckDB', 1275, Y - 115, 46);
text('one transaction', 1275, Y - 65, 34, 'middle', GREY);
rect(1125, Y - 35, 300, 80); text('events', 1275, Y + 18, 40);
rect(1125, Y + 80, 300, 80); text('window_revenue', 1275, Y + 133, 36);
arrow([[1465, Y + 15], [1550, Y + 15], [1640, Y + 15]], {});

arrow([[650, Y + 90], [650, 640], [650, 780]], {});
rect(470, 790, 360, 140);
text('booking-pipeline.dlq', 650, 848, 34);
text('bad bytes + error', 650, 900, 34, 'middle', GREY);

bolt(650, 670);
text('repeat, harmless', 700, 685, 36, 'start');
bolt(910, Y + 15);
text('repeat, harmless', 910, Y - 80, 36);
bolt(1552, Y + 15);
text('repeat, harmless', 1640, Y - 130, 36);
signature();
