// size: 2000x900
// out: images/stage7/idempotent_consumers/one_box.png
// Reader gets: rows and offsets are saved in one transaction, and the consumer starts from the saved offsets.
text('one DuckDB transaction: BEGIN ... COMMIT', 560, 90, 46);
rect(60, 140, 1000, 560, { strokeLineDash: [14, 10] });
highlight(590, 280, 400, 270);
text('deliveries', 310, 240, 44);
['partition 0, offset 49', 'partition 1, offset 49', 'partition 2, offset 49'].forEach((s, i) => { rect(100, 280 + i * 90, 420, 90); text(s, 310, 340 + i * 90, 38); });
text('kafka_offsets', 790, 240, 44);
['0   next 50', '1   next 50', '2   next 50'].forEach((s, i) => { rect(590, 280 + i * 90, 400, 90); text(s, 790, 340 + i * 90, 40); });
text('a crash before COMMIT undoes both', 560, 640, 42);
rect(1420, 330, 460, 170);
text('consumer', 1650, 400, 46);
text('assign() at 50, 50, 50', 1650, 460, 38);
arrow([[1070, 415], [1405, 415]], { stroke: BLUE });
text('read at start', 1240, 385, 40, 'middle', BLUE);
text('the bookmark is in your table, not in the consumer group', 60, 800, 42, 'start', GREY);
signature();
