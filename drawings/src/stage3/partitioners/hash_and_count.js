// size: 2000x1000
// out: images/stage3/partitioners/hash_and_count.png
// Reader gets: change the partition count or the hash, and the same key lands elsewhere.
const box = (x, y, w, s) => { rect(x, y, w, 120); text(s, x + w / 2, y + 74, 44); };
text('change the count', 70, 90, 52, 'start');
box(70, 440, 200, 'key 1006');
[['murmur2 % 3', 'partition 2', 250], ['murmur2 % 6', 'partition 5', 630]].forEach(([f, p, y]) => {
  arrow([[280, 500], [320, (500 + y + 60) / 2], [368, y + 60]], {});
  box(380, y, 320, f);
  arrow([[705, y + 60], [735, y + 60], [765, y + 60]], {});
  box(775, y, 250, p);
});
line(1085, 80, 1085, 900, { stroke: GREY, strokeWidth: 2 });
text('change the hash', 1150, 90, 52, 'start');
text('key 1006, 6 partitions', 1150, 150, 38, 'start', GREY);
highlight(1688, 638, 234, 104);
[['murmur2', 'Java, rpk', 'partition 5', 250], ['CRC32', 'Python default', 'partition 0', 630]].forEach(([f, who, p, y]) => {
  box(1150, y, 420, f);
  text(who, 1360, y + 175, 38, 'middle', GREY);
  arrow([[1580, y + 60], [1630, y + 60], [1668, y + 60]], {});
  box(1680, y, 250, p);
});
signature();
