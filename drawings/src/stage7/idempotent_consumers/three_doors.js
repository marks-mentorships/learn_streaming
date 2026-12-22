// size: 2000x1100
// out: images/stage7/idempotent_consumers/three_doors.png
// Reader gets: a second copy of a message does no harm at any of three kinds of sink.
text('the same message arrives twice', 1000, 80, 50);
[0, 1, 2].forEach(i => {
  const x = 60 + i * 650;
  arrow([[1000 + (i - 1) * 90, 115], [x + 290, 235]], {});
  rect(x, 250, 580, 700);
});
highlight(75, 815, 550, 70);
text('1. a list of ids', 350, 330, 46);
['evt-0016', 'evt-0018', 'evt-0021'].forEach((id, i) => { rect(180, 390 + i * 100, 340, 90); text(id, 350, 450 + i * 100, 42); });
text('evt-0018 is there', 350, 780, 40, 'middle', GREY);
text('skip it', 350, 865, 46);
highlight(725, 815, 550, 70);
text('2. two clocks', 1000, 330, 46);
text('in the table', 1000, 440, 40, 'middle', GREY);
text('booking 1001  09:30', 1000, 500, 42);
text('coming in', 1000, 610, 40, 'middle', GREY);
text('booking 1001  09:30', 1000, 670, 42);
text('not newer', 1000, 780, 40, 'middle', GREY);
text('change nothing', 1000, 865, 46);
highlight(1375, 815, 550, 70);
text('3. one box', 1650, 330, 46);
rect(1420, 390, 460, 330, { strokeLineDash: [12, 10] });
text('rows', 1650, 470, 44);
line(1450, 530, 1850, 530);
text('bookmark: next', 1650, 610, 42);
text('offset to read', 1650, 665, 42);
text('saved together', 1650, 780, 40, 'middle', GREY);
text('not read again', 1650, 865, 46);
signature();
