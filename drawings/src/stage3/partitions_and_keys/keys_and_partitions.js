// size: 2000x1150
// out: images/stage3/partitions_and_keys/keys_and_partitions.png
// Reader gets: the same booking id always lands in the same partition, in order; city as the key leaves one partition full.
text('key = booking_id', 90, 90, 52, 'start');
text('sent in this order, left to right', 90, 150, 38, 'start', GREY);
const sent = [['1006', 'created'], ['1006', 'paid'], ['1005', 'created'], ['1007', 'created'], ['1005', 'paid'], ['1007', 'paid']];
const col = { '1006': INK, '1005': BLUE, '1007': GREY };
const box = (x, y, id, what) => { rect(x, y, 190, 110, { stroke: col[id] }); text(id, x + 95, y + 50, 44, 'middle', col[id]); text(what, x + 95, y + 92, 34); };
sent.forEach(([id, what], i) => box(90 + i * 200, 180, id, what));
highlight(372, 462, 420, 130);
[['partition 0', '1006'], ['partition 1', '1007'], ['partition 2', '1005']].forEach(([name, id], p) => {
  const y = 470 + p * 190;
  text(name, 90, y + 68, 42, 'start');
  line(370, y - 14, 940, y - 14); line(370, y + 128, 940, y + 128);
  box(385, y, id, 'created'); box(590, y, id, 'paid');
});
arrow([[640, 310], [610, 380], [590, 442]], {});
line(1320, 80, 1320, 1040, { stroke: GREY, strokeWidth: 2 });
text('key = city', 1380, 90, 52, 'start');
text('373 events, 3 partitions', 1380, 150, 38, 'start', GREY);
[[88, 'partition 0'], [0, 'partition 1'], [285, 'partition 2']].forEach(([n, name], p) => {
  const x = 1375 + p * 200, h = n * 2.4;
  if (n) rect(x, 940 - h, 130, h, { fill: INK, fillStyle: 'hachure', hachureGap: 18, fillWeight: 1.4 });
  else line(x, 940, x + 130, 940);
  text(String(n), x + 65, 915 - h, 44);
  text(name, x + 65, 995, 34);
});
signature();
