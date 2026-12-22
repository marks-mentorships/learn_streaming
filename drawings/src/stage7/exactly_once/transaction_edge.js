// size: 2000x1100
// out: images/stage7/exactly_once/transaction_edge.png
// Reader gets: a Kafka transaction covers topics, and nothing outside Kafka.
text('Kafka transaction', 560, 90, 50);
rect(60, 140, 1000, 700, { strokeWidth: 6 });
const log = (name, y, value) => {
  text('topic ' + name, 110, y, 44, 'start');
  rect(110, y + 30, 520, 120); text(value, 370, y + 105, 44);
};
log('demo-tx-a', 230, 'room 1 booked');
log('demo-tx-b', 520, 'room 1 paid');
highlight(720, 440, 300, 130);
rect(720, 440, 300, 130); text('commit', 870, 525, 56);
arrow([[715, 470], [645, 340]], {});
arrow([[715, 545], [645, 630]], {});
text('both visible, or neither', 560, 780, 42, 'middle', GREY);
text('not covered', 1570, 90, 50, 'middle', BLUE);
cyl(1420, 190, 300, 240);
text('a DuckDB table', 1570, 500, 44);
rect(1420, 600, 300, 200);
line(1420, 600, 1570, 720); line(1720, 600, 1570, 720);
text('an email', 1570, 870, 44);
text('outside Kafka, make the sink idempotent', 60, 1030, 42, 'start', GREY);
signature();
