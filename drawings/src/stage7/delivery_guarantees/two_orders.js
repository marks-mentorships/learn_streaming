// size: 2000x1100
// out: images/stage7/delivery_guarantees/two_orders.png
// Reader gets: commit first and a crash loses the batch; write first and a crash repeats it.
const box = (x, y, w, s, opt) => { rect(x, y, w, 130, opt || {}); text(s, x + w / 2, y + 80, 44); };
const bolt = (x, y) => { line(x, y - 20, x - 30, y + 75, { strokeWidth: 6 }); line(x - 30, y + 75, x + 20, y + 65, { strokeWidth: 6 }); line(x + 20, y + 65, x - 10, y + 160, { strokeWidth: 6 }); text('crash', x, y + 215, 40); };
const cross = (x, y, w) => { line(x + 20, y + 15, x + w - 20, y + 115); line(x + w - 20, y + 15, x + 20, y + 115); };

text('at most once: commit first', 60, 90, 50, 'start');
box(60, 160, 430, 'commit offset');
arrow([[500, 225], [620, 225]], {});
bolt(720, 160);
arrow([[810, 225], [930, 225]], {});
box(940, 160, 430, 'write rows', { strokeLineDash: [12, 10] });
cross(940, 160, 430);
text('the batch is lost', 1430, 240, 46, 'start');
line(60, 470, 1940, 470, { stroke: GREY });

highlight(1545, 665, 360, 120);
text('at least once: write first', 60, 560, 50, 'start');
box(60, 650, 320, 'write rows');
arrow([[390, 715], [460, 715]], {});
bolt(540, 650);
arrow([[620, 715], [690, 715]], {});
box(700, 650, 390, 'commit offset', { strokeLineDash: [12, 10] });
cross(700, 650, 390);
arrow([[1095, 715], [1170, 715]], { stroke: BLUE });
box(1180, 650, 320, 'write rows');
text('after the restart', 1340, 615, 40, 'middle', BLUE);
text('the batch is', 1560, 710, 46, 'start');
text('written twice', 1560, 765, 46, 'start');
text('a repeat can be removed later. a loss leaves no trace.', 60, 1030, 42, 'start', GREY);
signature();
