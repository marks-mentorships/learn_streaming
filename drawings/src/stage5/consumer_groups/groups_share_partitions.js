// size: 2000x1200
// out: images/stage5/consumer_groups/groups_share_partitions.png
// Reader gets: inside a group the partitions are shared out; every group gets all of them; an extra member waits.
const py = i => 190 + i * 150;
// topic with 4 partitions
text('one topic, 4 partitions', 250, 100, 46);
[0, 1, 2, 3].forEach(i => { rect(90, py(i), 330, 100); text('partition ' + i, 255, py(i) + 65, 40); });
const box = (y, label, color) => { rect(860, y, 300, 76, color ? { stroke: color } : {}); text(label, 1010, y + 51, 38, 'middle', color || INK); };
const read = (y, s) => text(s, 1210, y + 51, 38, 'start');
// group revenue: two members
text('group "revenue": 2 members', 1190, 75, 44);
box(100, 'member 1'); read(100, 'partitions 0, 1');
box(195, 'member 2'); read(195, 'partitions 2, 3');
// group alerts: one member
text('group "alerts": 1 member', 1190, 345, 44);
box(375, 'member 1'); read(375, 'partitions 0, 1, 2, 3');
// group of five
text('a third group: 5 members', 1190, 540, 44);
highlight(856, 946, 308, 84);
[0, 1, 2, 3].forEach(i => { box(565 + i * 95, 'member ' + (i + 1)); read(565 + i * 95, 'partition ' + i); });
box(950, 'member 5'); read(950, 'nothing: it waits');
// each group reads the whole topic
rect(60, 160, 390, 610);
arrow([[465, 250], [650, 190], [840, 180]], {});
arrow([[465, 425], [650, 418], [840, 413]], {});
arrow([[465, 600], [640, 730], [840, 750]], {});
text('every group', 660, 300, 36, 'middle', GREY);
text('gets every message', 660, 346, 36, 'middle', GREY);
signature();
