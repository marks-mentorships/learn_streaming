// size: 2000x1150
// out: images/stage4/poll_loop/poll_loop.png
// Reader gets: poll has three results, all lead back to poll, and a bad message leaves to a side topic.
const box = (x, y, w, h, a, b) => { rect(x, y, w, h); text(a, x + w / 2, b ? y + h / 2 - 8 : y + h / 2 + 14, 44); if (b) text(b, x + w / 2, y + h / 2 + 40, 36, 'middle', GREY); };
highlight(78, 448, 384, 134);
box(70, 440, 400, 150, 'msg = poll(1.0)');
box(720, 80, 520, 150, 'None', 'nothing came in time');
box(720, 440, 520, 150, 'msg.error()', 'check it, usually raise');
box(720, 800, 520, 150, 'a message', 'decode, then work');
arrow([[380, 440], [500, 250], [715, 165]], {});
arrow([[470, 515], [715, 515]], {});
arrow([[380, 590], [500, 780], [715, 865]], {});
arrow([[720, 100], [350, 100], [240, 250], [220, 435]], {});
arrow([[720, 960], [350, 960], [230, 840], [220, 595]], {});
text('go round again', 480, 70, 36);
text('go round again', 480, 1010, 36);
arrow([[1245, 875], [1500, 875]], { stroke: BLUE });
text('cannot decode', 1370, 840, 34);
[0, 1, 2].forEach(i => rect(1510 + i * 125, 820, 125, 110));
text('bad', 1572, 888, 36);
text('demo-payments.dlq', 1697, 990, 40);
text('same bytes + error header', 1697, 1040, 34, 'middle', GREY);
signature();
