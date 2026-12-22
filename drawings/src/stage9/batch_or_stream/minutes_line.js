// size: 2000x1000
// out: images/stage9/batch_or_stream/minutes_line.png
// Reader gets: requests nobody acts on within minutes are batch; the rest are stream.
highlight(987, 130, 46, 700);
line(1010, 130, 1010, 830, { stroke: VIOLET, strokeWidth: 7 });
text('minutes', 1010, 100, 48);
arrow([[1000, 500], [500, 500], [60, 500]], {});
arrow([[1020, 500], [1500, 500], [1940, 500]], {});
text('once a month', 60, 580, 40, 'start', GREY);
text('within a second', 1940, 580, 40, 'end', GREY);
text('batch', 500, 100, 64);
text('stream', 1500, 100, 64);
const card = (x, y, a, b) => {
  rect(x - 175, y, 350, 150);
  text(a, x, y + 62, 40);
  text(b, x, y + 116, 40);
  ell(x, 500, 20, 20, { fill: INK, fillStyle: 'solid' });
  line(x, 500, x, y < 500 ? y + 150 : y);
};
card(230, 280, 'owner newsletter', 'list');
card(520, 640, 'cleaning plan', 'for tomorrow');
card(780, 280, 'city occupancy', 'table, hourly');
card(1230, 640, 'server error', 'alert');
card(1500, 280, 'booked room', 'hidden in the app');
card(1770, 640, 'spam message', 'blocked');
signature();
