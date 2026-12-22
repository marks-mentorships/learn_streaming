// size: 2000x1150
// out: images/stage6/duckdb_sink/topic_to_table.png
// Reader gets: a batch of messages becomes rows in a raw table, each row keeps partition and offset, and views sit on top.
const parts = [['evt-0002', 'evt-0007', 'evt-0010'], ['evt-0003', 'evt-0001', 'evt-0006'], ['evt-0004', 'evt-0005', 'evt-0005']];
text('topic micro-batch', 330, 500, 48);
parts.forEach((ids, p) => {
  const y = 570 + p * 140;
  text('partition ' + p, 45, y - 16, 36, 'start', GREY);
  ids.forEach((id, i) => {
    rect(45 + i * 190, y, 190, 90);
    text(id, 140 + i * 190, y + 58, 38);
  });
});
rect(690, 660, 220, 180);
text('batch of', 800, 740, 44);
text('100', 800, 800, 48);
arrow([[625, 750], [682, 750]], {});
arrow([[915, 750], [975, 750]], {});

const X = [985, 1210, 1420, 1720, 1960], TOP = 500, RH = 90;
highlight(X[2] + 6, TOP + 6, X[4] - X[2] - 12, RH * 5 - 12);
text('table raw_events', 1470, 470, 48);
const rows = [['event_id', 'amount', 'kafka_partition', 'kafka_offset'],
  ['evt-0002', '3600000', '0', '0'], ['evt-0003', '350000', '1', '0'],
  ['evt-0005', '450000', '2', '1'], ['evt-0005', '450000', '2', '2']];
rows.forEach((r, i) => r.forEach((s, j) => {
  rect(X[j], TOP + i * RH, X[j + 1] - X[j], RH);
  text(s, (X[j] + X[j + 1]) / 2, TOP + i * RH + 58, i ? 40 : 34);
}));
text('same event, two addresses', 1470, 1030, 40);

[['view booking_status', 'newest event per booking', 1000], ['view city_revenue', 'paid money per city', 1490]].forEach(([n, d, x]) => {
  rect(x, 90, 460, 170);
  text(n, x + 230, 165, 42);
  text(d, x + 230, 225, 36, 'middle', GREY);
  arrow([[x + 230, 415], [x + 230, 270]], { stroke: n.includes('status') ? INK : BLUE });
});
signature();
